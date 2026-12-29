"""Command-line interface for tesla-livecam."""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any

from tesla_livecam import __version__
from tesla_livecam.config import (
    AppConfig,
    default_config_path,
    load_config,
    render_default_config,
)
from tesla_livecam.doctor import doctor_passed, run_doctor
from tesla_livecam.errors import (
    AdapterUnavailableError,
    CaptureError,
    ConfigError,
    MediaValidationError,
    QueueError,
    TeslaLivecamError,
    UploadError,
)
from tesla_livecam.models import CAMERA_ANGLE_PRESETS, VALID_JOB_STATUSES, normalize_camera_name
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
        description="Capture 2026 Model Y Tesla Live-Cam recordings and auto-upload to storage.",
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
        help="Run the local HTTP trigger and background retry server",
    )
    p_serve.add_argument("--host", default=None, help="Override bind host")
    p_serve.add_argument("--port", type=int, default=None, help="Override bind port (1..65535)")

    subparsers.add_parser(
        "doctor",
        parents=[sub_global],
        help="Run environment, media toolchain, capture, and storage checks",
    )

    return parser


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
        target_path.write_text(render_default_config(), encoding="utf-8")
        created = True

    config = load_config(target_path)
    _configure_logging(config, args.json)

    recordings_dir = Path(config.general.recordings_dir).expanduser()
    state_dir = Path(config.general.state_dir).expanduser()
    recordings_dir.mkdir(parents=True, exist_ok=True)
    state_dir.mkdir(parents=True, exist_ok=True)
    if config.storage.backend == "local_dir":
        Path(config.storage.local_dir.dest_dir).expanduser().mkdir(parents=True, exist_ok=True)

    if args.json:
        _emit_json(
            {
                "config_path": str(target_path),
                "created": created,
                "recordings_dir": str(recordings_dir),
                "state_dir": str(state_dir),
            }
        )
    else:
        if created:
            print(f"Wrote config: {target_path}")
        else:
            print(f"Config already exists (not overwritten; pass --force to overwrite): {target_path}")
        print(f"Recordings directory: {recordings_dir}")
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
                print(
                    f"{job.id}  {job.status:<13}  attempts={job.attempt_count}/{job.max_attempts}  "
                    f"{job.filename}  {dest}"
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

    checks = run_doctor(config)
    passed = doctor_passed(checks)

    if args.json:
        _emit_json(
            {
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
