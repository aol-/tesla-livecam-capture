"""Command-line interface for tesla-livecam."""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import math
import os
import shlex
import sys
import uuid
from pathlib import Path
from typing import Any

from tesla_livecam import __version__
from tesla_livecam.clip30 import run_clip30_pass, watch_clip30_loop
from tesla_livecam.config import (
    AppConfig,
    default_config_path,
    expand_path,
    load_config,
    render_default_config,
)
from tesla_livecam.doctor import doctor_passed, run_doctor
from tesla_livecam.errors import (
    AdapterUnavailableError,
    CaptureError,
    ConfigError,
    IngestError,
    MediaValidationError,
    QueueError,
    TeslaLivecamError,
    UploadError,
)
from tesla_livecam.ingest import ingest_local_file, list_event_dir_ingest_files, scan_inbox
from tesla_livecam.models import (
    CAMERA_ANGLE_PRESETS,
    TESLA_USB_CAMERAS,
    VALID_JOB_STATUSES,
    normalize_camera_name,
    validate_event_id,
)
from tesla_livecam.mp4_slice import fsync_directory
from tesla_livecam.pipeline import LivecamPipeline
from tesla_livecam.queue import JobQueue
from tesla_livecam.reminders import check_and_notify_prerequisites
from tesla_livecam.server import VALID_CAPTURE_ADAPTERS, run_server

logger = logging.getLogger(__name__)


def _build_parser() -> argparse.ArgumentParser:
    sub_global = argparse.ArgumentParser(add_help=False)
    sub_global.add_argument(
        "--config",
        default=argparse.SUPPRESS,
        help="Path to TOML configuration file",
    )
    sub_global.add_argument(
        "--json",
        action="store_true",
        default=argparse.SUPPRESS,
        help="Emit machine-readable JSON output to stdout",
    )

    parser = argparse.ArgumentParser(
        prog="tesla-livecam",
        description="Capture 2026 Model Y Tesla Live-Cam & lossless 6-camera ~30s USB bundles and sync for editing.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Path to TOML configuration file",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        default=False,
        help="Emit machine-readable JSON output to stdout",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    p_init = subparsers.add_parser(
        "init",
        parents=[sub_global],
        help="Write default config.toml and initialize directories",
    )
    p_init.add_argument(
        "--force",
        action="store_true",
        help="Overwrite existing config file if it already exists",
    )

    p_capture = subparsers.add_parser(
        "capture",
        parents=[sub_global],
        help="Capture a Live-Cam recording and automatically upload it",
    )
    p_capture.add_argument("--adapter", default=None, help="Override capture adapter")
    p_capture.add_argument("--duration", type=int, default=None, help="Override capture duration (seconds)")
    p_capture.add_argument(
        "--camera",
        default=None,
        help=f"Optional camera angle tag (presets: {', '.join(CAMERA_ANGLE_PRESETS)}; default: all)",
    )
    p_capture.add_argument("--note", default=None, help="Optional metadata note for this recording")
    p_capture.add_argument(
        "--no-upload",
        action="store_true",
        help="Capture locally and enqueue without uploading immediately",
    )

    p_clip30 = subparsers.add_parser(
        "clip30",
        parents=[sub_global],
        help="Zero-dependency lossless last-~30s 6-camera USB extractor & Pixel 11 Pro pusher",
    )
    p_clip30.add_argument(
        "--usb-root",
        default=None,
        help="TeslaCam USB root, SavedClips/SentryClips event folder, or RecentClips directory",
    )
    p_clip30.add_argument(
        "--out-dir",
        default=None,
        help="Local outbox directory for extracted <event_id>/ bundles (Syncthing / staging)",
    )
    p_clip30.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Target clip duration in seconds (default: 30)",
    )
    p_clip30.add_argument(
        "--post-pad",
        type=float,
        default=None,
        help="Seconds to include after event.json trigger timestamp (default: 5)",
    )
    p_clip30.add_argument(
        "--source-mode",
        choices=("auto", "events", "saved", "sentry", "recent"),
        default="auto",
        help="Which TeslaCam source directories to inspect (default: auto)",
    )
    p_clip30.add_argument(
        "--include-recent",
        action="store_true",
        help="Also extract the latest ~30s window from RecentClips when scanning a TeslaCam root",
    )
    p_clip30.add_argument(
        "--latest-only",
        action="store_true",
        help="Process only the single latest discovered event",
    )
    p_clip30.add_argument(
        "--force",
        action="store_true",
        help="Re-extract events even if already marked extracted in clip30_state.json",
    )
    p_clip30.add_argument(
        "--cameras",
        default=None,
        help=f"Comma-separated camera filter (available: {', '.join(TESLA_USB_CAMERAS)})",
    )
    p_clip30.add_argument(
        "--settle-ms",
        type=int,
        default=None,
        help="Wait time in ms to verify live USB file size/mtime stability (default: 0 for --once, config for --watch)",
    )
    p_clip30.add_argument(
        "--push-url",
        default=None,
        help="HTTP PUT URL template (supports {gateway_ip}, {event_id}, {filename}, {camera})",
    )
    p_clip30.add_argument(
        "--push-token",
        default=None,
        help="Bearer token for --push-url / --gateway-port HTTP PUT",
    )
    p_clip30.add_argument(
        "--gateway-port",
        type=int,
        default=None,
        help="Auto-push via HTTP PUT to /proc/net/route default gateway IP on this port",
    )
    p_clip30.add_argument(
        "--gateway-iface",
        default=None,
        help="Preferred network interface (e.g. wlan0) when reading /proc/net/route",
    )
    p_clip30.add_argument(
        "--push-command",
        default=None,
        help="Custom push command template (supports {event_dir}, {event_id}, {file_path}, {filename}, {camera}, {sha256}, {gateway_ip})",
    )
    mode_grp = p_clip30.add_mutually_exclusive_group()
    mode_grp.add_argument(
        "--once",
        action="store_true",
        help="Run a single discovery, extraction, and push pass (default)",
    )
    mode_grp.add_argument(
        "--watch",
        action="store_true",
        help="Continuously watch --usb-root and push new ~30s bundles to Pixel 11 Pro",
    )
    p_clip30.add_argument(
        "--poll-interval",
        type=float,
        default=None,
        help="Watch mode polling interval in seconds (default: 2)",
    )

    p_ingest = subparsers.add_parser(
        "ingest",
        parents=[sub_global],
        help="Ingest synced Pixel 11 Pro 6-camera bundles from watched inbox or an explicit path",
    )
    p_ingest.add_argument(
        "--inbox",
        default=None,
        help="Override inbox directory to scan (default: general.inbox_dir)",
    )
    p_ingest.add_argument(
        "--path",
        default=None,
        help="Ingest an explicit event folder or .mp4 file directly",
    )
    p_ingest.add_argument(
        "--event-id",
        default=None,
        help="Explicit event_id when using --path",
    )
    p_ingest.add_argument(
        "--keep-inbox",
        action="store_true",
        help="Keep files in inbox after ingesting instead of removing them",
    )
    p_ingest.add_argument(
        "--no-upload",
        action="store_true",
        help="Ingest locally and enqueue without running storage upload immediately",
    )

    p_status = subparsers.add_parser(
        "status",
        parents=[sub_global],
        help="Show queue counts and recent recording jobs",
    )
    p_status.add_argument("--status", default=None, help="Filter jobs by status")
    p_status.add_argument("--limit", type=int, default=50, help="Maximum number of jobs to show (1..500)")

    p_retry = subparsers.add_parser(
        "retry",
        parents=[sub_global],
        help="Recover interrupted uploads and retry pending jobs",
    )
    p_retry.add_argument(
        "--include-failed",
        action="store_true",
        help="Also retry jobs that exhausted max_attempts",
    )
    p_retry.add_argument("--id", dest="job_id", default=None, help="Retry a specific job ID")

    p_serve = subparsers.add_parser(
        "serve",
        parents=[sub_global],
        help="Run the 6-Camera Web Studio, streaming PUT /ingest server, and background retry loop",
    )
    p_serve.add_argument("--host", default=None, help="Override bind host")
    p_serve.add_argument("--port", type=int, default=None, help="Override bind port (1..65535)")

    p_doctor = subparsers.add_parser(
        "doctor",
        parents=[sub_global],
        help="Run environment, media toolchain, Radxa Cubie A7 SBC/USB, disk, capture, and storage pre-flight checks",
    )
    p_doctor.add_argument(
        "--sbc",
        action="store_true",
        help="Run in Radxa Cubie A7 / Linux glovebox SBC pre-flight mode (ffmpeg/ffprobe optional; validates outbox & USB readiness)",
    )
    p_doctor.add_argument(
        "--usb-root",
        default=None,
        help="Optional TeslaCam USB mount or event directory to inspect read-only",
    )

    return parser


def _parse_cameras_csv(raw_csv: str | None) -> set[str] | None:
    if raw_csv is None or not raw_csv.strip():
        return None
    cams: set[str] = set()
    for part in raw_csv.split(","):
        cleaned = part.strip()
        if cleaned:
            cams.add(normalize_camera_name(cleaned))
    if not cams:
        raise ConfigError("--cameras must contain at least one valid camera name")
    return cams


def _parse_push_command(raw_cmd: str | None) -> list[str] | None:
    if raw_cmd is None:
        return None
    try:
        tokens = shlex.split(raw_cmd)
    except ValueError as exc:
        raise ConfigError(f"Invalid --push-command quoting: {exc}") from exc
    if not tokens:
        raise ConfigError("--push-command must not be empty")
    return tokens


def _validate_cli_args(args: argparse.Namespace) -> None:
    cmd = args.command
    if cmd == "capture":
        if args.duration is not None and args.duration <= 0:
            raise ConfigError(f"--duration must be > 0, got {args.duration}")
        if args.adapter is not None and args.adapter not in VALID_CAPTURE_ADAPTERS:
            raise ConfigError(
                f"Invalid --adapter {args.adapter!r}; expected one of {VALID_CAPTURE_ADAPTERS}"
            )
        if args.camera is not None:
            normalize_camera_name(args.camera)
    elif cmd == "clip30":
        if args.duration is not None and (not math.isfinite(args.duration) or args.duration <= 0):
            raise ConfigError(f"--duration must be finite and > 0, got {args.duration}")
        if args.post_pad is not None and (not math.isfinite(args.post_pad) or args.post_pad < 0):
            raise ConfigError(f"--post-pad must be finite and >= 0, got {args.post_pad}")
        if args.settle_ms is not None and args.settle_ms < 0:
            raise ConfigError(f"--settle-ms must be >= 0, got {args.settle_ms}")
        if args.gateway_port is not None and not (0 <= args.gateway_port <= 65535):
            raise ConfigError(f"--gateway-port must be between 0 and 65535, got {args.gateway_port}")
        if args.poll_interval is not None and (not math.isfinite(args.poll_interval) or args.poll_interval <= 0):
            raise ConfigError(f"--poll-interval must be finite and > 0, got {args.poll_interval}")
        _parse_cameras_csv(args.cameras)
        _parse_push_command(args.push_command)
    elif cmd == "ingest":
        if args.event_id is not None:
            validate_event_id(args.event_id)
    elif cmd == "status":
        if args.status is not None and args.status not in VALID_JOB_STATUSES:
            raise ConfigError(
                f"Invalid --status {args.status!r}; expected one of {VALID_JOB_STATUSES}"
            )
        if args.limit < 1 or args.limit > 500:
            raise ConfigError(f"--limit must be between 1 and 500, got {args.limit}")
    elif cmd == "serve":
        if args.host is not None and not args.host.strip():
            raise ConfigError("--host must not be empty")
        if args.port is not None and (args.port < 1 or args.port > 65535):
            raise ConfigError(f"--port must be between 1 and 65535, got {args.port}")


def _configure_logging(config: AppConfig, json_mode: bool) -> None:
    if json_mode:
        logging.basicConfig(level=logging.CRITICAL + 1, force=True)
        return
    level_name = (config.general.log_level or "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        force=True,
    )


def _emit_json(payload: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(payload, indent=2) + "\n")
    sys.stdout.flush()


def _resolve_init_target(config_arg: str | None) -> Path:
    if config_arg:
        return Path(config_arg).expanduser()
    env_path = os.environ.get("TESLA_LIVECAM_CONFIG", "").strip()
    if env_path:
        return Path(env_path).expanduser()
    return default_config_path()


def _handle_init(args: argparse.Namespace) -> int:
    target_path = _resolve_init_target(args.config)
    existed = target_path.exists()
    created = False

    if not existed or args.force:
        target_path.parent.mkdir(parents=True, exist_ok=True)
        tmp_cfg = target_path.with_name(f".{target_path.name}.part.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
        try:
            with tmp_cfg.open("w", encoding="utf-8") as fh:
                fh.write(render_default_config())
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_cfg, target_path)
            fsync_directory(target_path.parent)
        finally:
            tmp_cfg.unlink(missing_ok=True)
        created = True

    config = load_config(target_path)
    _configure_logging(config, args.json)

    recordings_dir = Path(config.general.recordings_dir).expanduser()
    inbox_dir = Path(config.general.inbox_dir).expanduser()
    state_dir = Path(config.general.state_dir).expanduser()
    recordings_dir.mkdir(parents=True, exist_ok=True)
    inbox_dir.mkdir(parents=True, exist_ok=True)
    state_dir.mkdir(parents=True, exist_ok=True)
    if config.storage.backend == "local_dir":
        Path(config.storage.local_dir.dest_dir).expanduser().mkdir(parents=True, exist_ok=True)

    if args.json:
        _emit_json(
            {
                "config_path": str(target_path),
                "created": created,
                "recordings_dir": str(recordings_dir),
                "inbox_dir": str(inbox_dir),
                "state_dir": str(state_dir),
            }
        )
    else:
        if created:
            print(f"Wrote config: {target_path}")
        else:
            print(f"Config already exists (not overwritten; pass --force to overwrite): {target_path}")
        print(f"Recordings directory: {recordings_dir}")
        print(f"Watched inbox dir:    {inbox_dir}")
        print(f"State directory:      {state_dir}")
        if config.storage.backend == "local_dir":
            print(f"Local upload dest:    {Path(config.storage.local_dir.dest_dir).expanduser()}")
    return 0


def _handle_capture(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    _configure_logging(config, args.json)

    with LivecamPipeline(config) as pipeline:
        job = pipeline.capture_and_upload(
            adapter_override=args.adapter,
            duration_override=args.duration,
            note=args.note,
            no_upload=args.no_upload,
            camera=args.camera,
        )

    if args.no_upload:
        upload_ok = False
        exit_code = 0
    elif job.status == "uploaded":
        upload_ok = True
        exit_code = 0
    else:
        upload_ok = False
        exit_code = 4

    if args.json:
        _emit_json(
            {
                "job": job.to_dict(),
                "capture_ok": True,
                "upload_ok": upload_ok,
            }
        )
    else:
        print(f"Job ID:     {job.id}")
        print(f"Camera:     {job.camera}")
        print(f"Local file: {job.local_path}")
        print(f"Sidecar:    {job.sidecar_path}")
        if job.fcpxml_path:
            print(f"FCPXML:     {job.fcpxml_path}")
        print(f"Status:     {job.status}")
        if job.remote_uri:
            print(f"Remote URI: {job.remote_uri}")
        if job.last_error:
            print(f"Error:      {job.last_error}")
    return exit_code


def _handle_clip30(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    _configure_logging(config, args.json)

    c30 = config.clip30
    usb_raw = args.usb_root if args.usb_root is not None else c30.usb_root
    if not usb_raw or not str(usb_raw).strip():
        raise ConfigError(
            "Missing Tesla USB source path: pass --usb-root <dir> or set [clip30].usb_root in config.toml"
        )
    usb_root = expand_path(usb_raw)
    out_dir = expand_path(args.out_dir) if args.out_dir is not None else Path(c30.out_dir).expanduser()
    duration = float(args.duration if args.duration is not None else c30.clip_seconds)
    post_pad = float(args.post_pad if args.post_pad is not None else c30.post_pad_seconds)
    settle_ms = (
        args.settle_ms
        if args.settle_ms is not None
        else (c30.settle_ms if args.watch else 0)
    )
    push_url = args.push_url if args.push_url is not None else c30.push_url
    push_token = args.push_token if args.push_token is not None else c30.push_token
    gateway_port = args.gateway_port if args.gateway_port is not None else c30.gateway_port
    gateway_iface = args.gateway_iface if args.gateway_iface is not None else c30.gateway_iface
    poll_interval = float(
        args.poll_interval if args.poll_interval is not None else c30.poll_interval_seconds
    )
    cameras_filter = _parse_cameras_csv(args.cameras)
    push_cmd_override = _parse_push_command(args.push_command)

    common_kwargs: dict[str, Any] = {
        "duration_seconds": duration,
        "post_pad_seconds": post_pad,
        "source_mode": args.source_mode,
        "include_recent": bool(args.include_recent),
        "latest_only": bool(args.latest_only),
        "force_reextract": bool(args.force),
        "cameras_filter": cameras_filter,
        "settle_ms": settle_ms,
        "push_url": push_url,
        "push_token": push_token,
        "gateway_port": gateway_port,
        "gateway_iface": gateway_iface,
        "push_command_argv": (
            push_cmd_override if push_cmd_override is not None else c30.push_command_argv
        ),
        "push_timeout_seconds": c30.push_timeout_seconds,
    }

    if args.watch:
        summary = watch_clip30_loop(
            usb_root=usb_root,
            out_dir=out_dir,
            state_dir=config.general.state_dir,
            poll_interval_seconds=poll_interval,
            **common_kwargs,
        )
    else:
        summary = run_clip30_pass(
            usb_root=usb_root,
            out_dir=out_dir,
            state_dir=config.general.state_dir,
            **common_kwargs,
        )

    if summary.push_pending > 0:
        exit_code = 4
    elif summary.extracted == 0 and summary.errors:
        exit_code = 3
    else:
        exit_code = 0

    if args.json:
        _emit_json(summary.to_dict())
    else:
        print(
            f"clip30 summary: discovered={summary.discovered} extracted={summary.extracted} "
            f"skipped_existing={summary.skipped_existing} unready={summary.skipped_unready} "
            f"pushed={summary.pushed} push_pending={summary.push_pending}"
        )
        for b in summary.bundles:
            cams = ", ".join(c.camera for c in b.clips)
            print(
                f"  - {b.event_id}: {b.camera_count} cams ({cams}) ~{b.duration_seconds:.1f}s -> {b.bundle_dir}"
            )
        for err in summary.errors:
            print(f"  ! {err}")
    return exit_code


def _handle_ingest(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    _configure_logging(config, args.json)

    with LivecamPipeline(config) as pipeline:
        if args.path is not None:
            target = expand_path(args.path)
            if not target.exists():
                raise ConfigError(f"Ingest --path does not exist: {target}")
            outcomes = []
            if target.is_dir():
                ev_id = validate_event_id(args.event_id or target.name)
                files = list_event_dir_ingest_files(target)
                for f in files:
                    outcomes.append(
                        ingest_local_file(
                            pipeline,
                            src_path=f,
                            event_id=ev_id,
                            source_detail="cli",
                            no_upload=args.no_upload,
                        )
                    )
            else:
                ev_id = validate_event_id(args.event_id or target.stem)
                outcomes.append(
                    ingest_local_file(
                        pipeline,
                        src_path=target,
                        event_id=ev_id,
                        source_detail="cli",
                        no_upload=args.no_upload,
                    )
                )

            any_retry = (
                not args.no_upload
                and any(o.job is not None and o.job.status != "uploaded" for o in outcomes)
            )
            payload = {
                "scanned": len(outcomes),
                "ingested": sum(0 if o.deduplicated else 1 for o in outcomes),
                "deduplicated": sum(1 if o.deduplicated else 0 for o in outcomes),
                "items": [o.to_dict() for o in outcomes],
            }
            if args.json:
                _emit_json(payload)
            else:
                print(
                    f"Ingested {payload['ingested']} file(s) "
                    f"(deduplicated={payload['deduplicated']}) into {config.general.recordings_dir}"
                )
            return 4 if any_retry else 0

        inbox_override = expand_path(args.inbox) if args.inbox is not None else None
        keep_override = True if args.keep_inbox else None
        summary = scan_inbox(
            pipeline,
            inbox_dir=inbox_override,
            keep_inbox=keep_override,
            no_upload=args.no_upload,
        )

    any_retry = (
        not args.no_upload
        and any(o.job is not None and o.job.status != "uploaded" for o in summary.items)
    )
    exit_code = 1 if (summary.errors and summary.ingested == 0) else (4 if any_retry else 0)
    if args.json:
        _emit_json(summary.to_dict())
    else:
        print(
            f"Inbox scan: scanned={summary.scanned} ingested={summary.ingested} "
            f"deduplicated={summary.deduplicated} deferred={summary.deferred_unready}"
        )
        for err in summary.errors:
            print(f"  ! {err}")
    return exit_code


def _handle_status(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    _configure_logging(config, args.json)

    state_dir = Path(config.general.state_dir).expanduser()
    with JobQueue(state_dir / "queue.db") as queue:
        counts = queue.counts_by_status()
        jobs = queue.list_jobs(status=args.status, limit=args.limit)

    if args.json:
        _emit_json(
            {
                "counts": counts,
                "jobs": [job.to_dict() for job in jobs],
            }
        )
    else:
        print("Queue counts:", ", ".join(f"{k}={v}" for k, v in sorted(counts.items())) or "empty")
        if not jobs:
            print("No matching jobs.")
        else:
            for job in jobs:
                dest = job.remote_uri or job.last_error or "-"
                ev_tag = f"[{job.event_id}] " if job.event_id else ""
                print(
                    f"{job.id}  {job.status:<13}  attempts={job.attempt_count}/{job.max_attempts}  "
                    f"{ev_tag}{job.filename}  {dest}"
                )
    return 0


def _handle_retry(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    _configure_logging(config, args.json)

    with LivecamPipeline(config) as pipeline:
        summary = pipeline.retry_pending(
            include_failed=args.include_failed,
            job_id=args.job_id,
        )

    try:
        check_and_notify_prerequisites(config)
    except Exception:
        logger.debug("Prerequisite reminder check failed during retry", exc_info=True)

    exit_code = 0 if (summary.failed == 0 and summary.requeued == 0) else 4
    if args.json:
        _emit_json(dataclasses.asdict(summary))
    else:
        print(
            f"Retry summary: checked={summary.checked} succeeded={summary.succeeded} "
            f"requeued={summary.requeued} failed={summary.failed} skipped={summary.skipped}"
        )
        for err in summary.errors:
            print(f"  - {err}")
    return exit_code


def _handle_serve(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    _configure_logging(config, args.json)

    if args.host is not None:
        config.server.host = args.host.strip()
    if args.port is not None:
        config.server.port = args.port

    run_server(config)
    return 0


def _handle_doctor(args: argparse.Namespace) -> int:
    config = load_config(args.config)
    _configure_logging(config, args.json)

    sbc_mode = bool(getattr(args, "sbc", False))
    usb_override = getattr(args, "usb_root", None)
    checks = run_doctor(config, sbc_mode=sbc_mode, usb_root_override=usb_override)
    passed = doctor_passed(checks)

    if args.json:
        _emit_json(
            {
                "version": __version__,
                "mode": "sbc" if sbc_mode else "workstation",
                "passed": passed,
                "checks": [dataclasses.asdict(c) for c in checks],
            }
        )
    else:
        for check in checks:
            req_tag = "required" if check.required else "optional"
            print(f"[{check.status.upper():<4}] {check.name} ({req_tag}): {check.detail}")
            if check.hint:
                print(f"       Hint: {check.hint}")
        print(f"Doctor result: {'PASSED' if passed else 'FAILED'}")

    return 0 if passed else 1


def _exit_code_for_error(exc: Exception) -> int:
    if isinstance(exc, ConfigError):
        return 2
    if isinstance(exc, (AdapterUnavailableError, CaptureError, MediaValidationError)):
        return 3
    if isinstance(exc, UploadError):
        return 4
    if isinstance(exc, IngestError):
        return 3
    if isinstance(exc, QueueError):
        return 1
    if isinstance(exc, TeslaLivecamError):
        return 1
    return 1


def main(argv: list[str] | None = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    json_requested = "--json" in raw_argv

    parser = _build_parser()
    try:
        args = parser.parse_args(raw_argv)
    except SystemExit as exc:
        code = int(exc.code) if isinstance(exc.code, int) else 2
        if code != 0 and json_requested:
            _emit_json(
                {
                    "error": "Invalid CLI arguments",
                    "error_type": "ConfigError",
                    "exit_code": 2,
                }
            )
            return 2
        return code

    json_mode = bool(getattr(args, "json", False))

    try:
        _validate_cli_args(args)
        if args.command == "init":
            return _handle_init(args)
        if args.command == "capture":
            return _handle_capture(args)
        if args.command == "clip30":
            return _handle_clip30(args)
        if args.command == "ingest":
            return _handle_ingest(args)
        if args.command == "status":
            return _handle_status(args)
        if args.command == "retry":
            return _handle_retry(args)
        if args.command == "serve":
            return _handle_serve(args)
        if args.command == "doctor":
            return _handle_doctor(args)
        raise ConfigError(f"Unknown command: {args.command}")
    except Exception as exc:
        code = _exit_code_for_error(exc)
        if json_mode:
            _emit_json(
                {
                    "error": str(exc),
                    "error_type": exc.__class__.__name__,
                    "exit_code": code,
                }
            )
        else:
            sys.stderr.write(f"Error ({exc.__class__.__name__}): {exc}\n")
        return code


if __name__ == "__main__":
    raise SystemExit(main())
