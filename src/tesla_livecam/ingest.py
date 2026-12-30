"""Workstation deferred-Wi-Fi ingest, watched inbox scanner, multi-camera event aggregator,
and lossless GOP-aligned In/Out trimmer for 6-camera Tesla bundles and Live-Cam clips.
"""

from __future__ import annotations

import contextlib
import hashlib
import json
import logging
import os
import re
import subprocess
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any

from tesla_livecam.config import AppConfig
from tesla_livecam.errors import (
    CaptureError,
    ConfigError,
    IngestError,
    MediaValidationError,
    MP4FormatError,
    QueueError,
)
from tesla_livecam.media import (
    build_fcpxml,
    build_multicam_fcpxml,
    build_recording_paths,
    compute_sha256,
    normalize_to_faststart,
    probe_media_or_stdlib,
    resolve_binary,
    write_fcpxml,
    write_sidecar,
)
from tesla_livecam.models import (
    TESLA_CLIP_FILENAME_RE,
    TESLA_USB_CAMERAS,
    CaptureResult,
    JobRecord,
    JobStatus,
    detect_camera_from_filename,
    format_iso_utc,
    normalize_camera_name,
    utc_now_iso,
    validate_event_id,
)
from tesla_livecam.mp4_slice import (
    extract_mp4_udta_tags,
    extract_sei_telemetry,
    fsync_directory,
    is_faststart_mp4,
    is_mp4_ready,
    parse_mp4_segment,
    relocate_moov_to_faststart,
    slice_mp4_gop,
)
from tesla_livecam.queue import flock_guard

if TYPE_CHECKING:
    from tesla_livecam.pipeline import LivecamPipeline

logger = logging.getLogger(__name__)

MAX_INGEST_BYTES = 512 * 1024 * 1024  # 512 MiB per PUT /ingest stream
MAX_METADATA_INGEST_BYTES = 16 * 1024 * 1024  # 16 MiB for event.json / thumb.png
_SAFE_FILENAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,160}$")
_HEX_SHA256_RE = re.compile(r"^[0-9a-fA-F]{64}$")
_CAMERA_ORDER: dict[str, int] = {cam: i for i, cam in enumerate(TESLA_USB_CAMERAS)}


class IngestTooLargeError(IngestError):
    """Raised when a streamed ingest payload exceeds MAX_INGEST_BYTES."""


@dataclass(slots=True)
class IngestItemOutcome:
    """Result of ingesting a single `.mp4`, `event.json`, or `thumb.png` file."""

    kind: str  # "video" | "metadata"
    event_id: str
    filename: str
    local_path: str
    size_bytes: int
    sha256: str
    deduplicated: bool = False
    faststart_preserved: bool = False
    job: JobRecord | None = None

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["job"] = self.job.to_dict() if self.job is not None else None
        return payload


@dataclass(slots=True)
class InboxScanSummary:
    """Summary of scanning and ingesting `general.inbox_dir`."""

    scanned: int = 0
    ingested: int = 0
    deduplicated: int = 0
    deferred_unready: int = 0
    errors: list[str] = field(default_factory=list)
    items: list[IngestItemOutcome] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "scanned": self.scanned,
            "ingested": self.ingested,
            "deduplicated": self.deduplicated,
            "deferred_unready": self.deferred_unready,
            "errors": list(self.errors),
            "items": [item.to_dict() for item in self.items],
        }


def validate_ingest_filename(raw_filename: str) -> str:
    """Validate an ingest filename (`*.mp4`, `event.json`, or `thumb.png`)."""
    if not isinstance(raw_filename, str):
        raise ConfigError("Ingest filename must be a string")
    cleaned = raw_filename.strip()
    if not cleaned or ".." in cleaned or "/" in cleaned or "\\" in cleaned:
        raise ConfigError(f"Invalid ingest filename: {raw_filename!r}")
    if not _SAFE_FILENAME_RE.fullmatch(cleaned):
        raise ConfigError(f"Unsafe ingest filename: {cleaned!r}")

    lower = cleaned.lower()
    if lower in ("event.json", "thumb.png"):
        return lower
    if lower.endswith(".mp4"):
        return cleaned
    raise ConfigError(
        f"Unsupported ingest file type {cleaned!r} (expected *.mp4, event.json, or thumb.png)"
    )


def validate_expected_sha256(raw_sha256: str | None) -> str | None:
    """Normalize and validate an optional expected 64-hex-char SHA-256 digest."""
    if raw_sha256 is None:
        return None
    cleaned = raw_sha256.strip().lower()
    if not cleaned:
        return None
    if not _HEX_SHA256_RE.fullmatch(cleaned):
        raise ConfigError(f"Invalid SHA-256 hex digest: {raw_sha256!r}")
    return cleaned


def _event_lock_path(pipeline: LivecamPipeline, event_id: str) -> Path:
    digest = hashlib.sha256(event_id.encode("utf-8")).hexdigest()[:16]
    return pipeline.state_dir / f"event_{digest}.lock"


def _mirror_metadata_to_local_dir(
    config: AppConfig,
    event_id: str,
    src_path: Path,
    *,
    upload_lock_path: Path | None = None,
) -> None:
    if config.storage.backend != "local_dir":
        return
    dest_dir = Path(config.storage.local_dir.dest_dir).expanduser() / event_id
    lock_ctx = (
        flock_guard(upload_lock_path)
        if upload_lock_path is not None
        else contextlib.nullcontext()
    )
    with lock_ctx:
        tmp = dest_dir / f".{src_path.name}.part.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
        try:
            dest_dir.mkdir(parents=True, exist_ok=True)
            data = src_path.read_bytes()
            with tmp.open("wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, dest_dir / src_path.name)
            fsync_directory(dest_dir)
        except OSError as exc:
            logger.warning("Best-effort mirror of %s to %s failed: %s", src_path.name, dest_dir, exc)
        finally:
            tmp.unlink(missing_ok=True)


def read_event_metadata(recordings_dir: Path, event_id: str) -> dict[str, Any]:
    """Read `event.json` from `<recordings_dir>/<event_id>/event.json` if present."""
    ev_path = Path(recordings_dir).expanduser() / event_id / "event.json"
    if not ev_path.is_file():
        return {}
    try:
        parsed = json.loads(ev_path.read_text(encoding="utf-8"))
        return parsed if isinstance(parsed, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def refresh_event_multicam_fcpxml(
    pipeline: LivecamPipeline,
    event_id: str,
    note: str | None = None,
    *,
    _holds_event_lock: bool = False,
) -> Path | None:
    """Regenerate `<recordings_dir>/<event_id>/<event_id>.fcpxml` for all cameras in `event_id`."""
    if not pipeline.config.storage.generate_fcpxml:
        return None
    lock_ctx = (
        contextlib.nullcontext()
        if _holds_event_lock
        else flock_guard(_event_lock_path(pipeline, event_id))
    )
    with lock_ctx:
        jobs = _dedupe_latest_camera_jobs(pipeline.queue.list_event_jobs(event_id))
        if not jobs:
            return None
        rec_root = Path(pipeline.config.general.recordings_dir).expanduser()
        event_dir = rec_root / event_id
        event_dir.mkdir(parents=True, exist_ok=True)
        event_meta = read_event_metadata(rec_root, event_id)
        fcpxml_content = build_multicam_fcpxml(
            event_id=event_id,
            jobs=jobs,
            vehicle=pipeline.config.general.vehicle,
            event_meta=event_meta,
            note=note,
        )
        out_fcpxml = event_dir / f"{event_id}.fcpxml"
        write_fcpxml(out_fcpxml, fcpxml_content)
        _mirror_metadata_to_local_dir(
            pipeline.config,
            event_id,
            out_fcpxml,
            upload_lock_path=pipeline.upload_lock_path,
        )
        return out_fcpxml


def ingest_event_stream(
    pipeline: LivecamPipeline,
    event_id: str,
    filename: str,
    stream_writer: Callable[[Any], int],
    *,
    expected_sha256: str | None = None,
    source_detail: str = "http:put",
    camera_hint: str | None = None,
    note: str | None = None,
    no_upload: bool = False,
) -> IngestItemOutcome:
    """Stream an incoming file into `<recordings_dir>/<event_id>/<filename>`, verify SHA-256,
    deduplicate, preserve already-`+faststart` MP4s without double-remuxing, extract `0x424242`
    SEI summary, enqueue, and upload.
    """
    clean_event_id = validate_event_id(event_id)
    clean_filename = validate_ingest_filename(filename)
    want_sha256 = validate_expected_sha256(expected_sha256)

    rec_root = Path(pipeline.config.general.recordings_dir).expanduser()
    event_dir = rec_root / clean_event_id
    event_dir.mkdir(parents=True, exist_ok=True)

    final_path = event_dir / clean_filename
    part_path = event_dir / f".{clean_filename}.ingest.{os.getpid()}.{uuid.uuid4().hex[:8]}.part"

    is_meta = clean_filename in ("event.json", "thumb.png")
    byte_cap = MAX_METADATA_INGEST_BYTES if is_meta else MAX_INGEST_BYTES

    hasher = hashlib.sha256()
    written = 0

    class _HashingSink:
        def __init__(self, fh: Any) -> None:
            self._fh = fh

        def write(self, data: bytes | memoryview) -> int:
            nonlocal written
            n = len(data)
            if written + n > byte_cap:
                raise IngestTooLargeError(
                    f"Ingest payload for {clean_filename} exceeds {byte_cap} byte limit"
                )
            self._fh.write(data)
            hasher.update(data)
            written += n
            return n

    try:
        with part_path.open("wb") as raw_fh:
            sink = _HashingSink(raw_fh)
            stream_writer(sink)
            raw_fh.flush()
            os.fsync(raw_fh.fileno())

        if written <= 0:
            raise IngestError(f"Ingest payload for {clean_event_id}/{clean_filename} is empty (0 bytes)")

        actual_sha256 = hasher.hexdigest()
        if want_sha256 is not None and actual_sha256 != want_sha256:
            raise IngestError(
                f"SHA-256 mismatch for {clean_event_id}/{clean_filename}: "
                f"expected {want_sha256}, got {actual_sha256}"
            )

        if is_meta:
            if clean_filename == "event.json":
                try:
                    parsed_meta = json.loads(part_path.read_text(encoding="utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise IngestError(f"Invalid JSON in event.json: {exc}") from exc
                if not isinstance(parsed_meta, dict):
                    raise IngestError("event.json must contain a JSON object")

            with flock_guard(_event_lock_path(pipeline, clean_event_id)):
                dedup_meta = (
                    final_path.is_file()
                    and final_path.stat().st_size == written
                    and compute_sha256(final_path) == actual_sha256
                )
                if dedup_meta:
                    part_path.unlink(missing_ok=True)
                else:
                    os.replace(part_path, final_path)
                    fsync_directory(final_path.parent)
                _mirror_metadata_to_local_dir(
                    pipeline.config,
                    clean_event_id,
                    final_path,
                    upload_lock_path=pipeline.upload_lock_path,
                )
                if clean_filename == "event.json":
                    refresh_event_multicam_fcpxml(
                        pipeline, clean_event_id, _holds_event_lock=True
                    )
            return IngestItemOutcome(
                kind="metadata",
                event_id=clean_event_id,
                filename=clean_filename,
                local_path=str(final_path),
                size_bytes=written,
                sha256=actual_sha256,
                deduplicated=dedup_meta,
                faststart_preserved=False,
                job=None,
            )

        with flock_guard(_event_lock_path(pipeline, clean_event_id)):
            # Video (.mp4) ingest path: check deduplication under per-event lock before touching final_path
            existing_job = pipeline.queue.find_ingested_job(
                clean_event_id, clean_filename, actual_sha256
            )
            if existing_job is not None and Path(existing_job.local_path).is_file():
                part_path.unlink(missing_ok=True)
                return IngestItemOutcome(
                    kind="video",
                    event_id=clean_event_id,
                    filename=clean_filename,
                    local_path=existing_job.local_path,
                    size_bytes=existing_job.size_bytes,
                    sha256=existing_job.sha256,
                    deduplicated=True,
                    faststart_preserved=True,
                    job=existing_job,
                )

            # Validate & ensure `+faststart` WITHOUT double-remuxing already-`+faststart` MP4s!
            faststart_preserved = False
            if is_faststart_mp4(part_path):
                if not is_mp4_ready(part_path):
                    # May be a multi-track faststart MP4; probe_media_or_stdlib below will verify it.
                    pass
                os.replace(part_path, final_path)
                fsync_directory(final_path.parent)
                faststart_preserved = True
            else:
                # Trailing-moov MP4: use lossless pure-Python faststart relocator for single-track video
                # so udta city/street tags & 0x424242 SEI NALs remain 100% preserved!
                try:
                    parsed_seg = parse_mp4_segment(part_path)
                except MP4FormatError:
                    parsed_seg = None

                if parsed_seg is not None and parsed_seg.num_tracks == 1:
                    relocate_moov_to_faststart(part_path, final_path)
                    part_path.unlink(missing_ok=True)
                    faststart_preserved = True
                else:
                    normalize_to_faststart(
                        part_path,
                        final_path,
                        ffmpeg_bin=pipeline.config.capture.ffmpeg_bin,
                        keep_audio=pipeline.config.capture.keep_audio,
                    )
                    part_path.unlink(missing_ok=True)

            outcome = _finalize_ingested_mp4(
                pipeline=pipeline,
                event_id=clean_event_id,
                final_mp4=final_path,
                source_detail=source_detail,
                camera_hint=camera_hint,
                note=note,
                no_upload=True,
                faststart_preserved=faststart_preserved,
                _holds_event_lock=True,
            )

        if not no_upload and not outcome.deduplicated and outcome.job is not None:
            outcome.job = pipeline.upload_job(outcome.job.id)
        return outcome
    except Exception:
        part_path.unlink(missing_ok=True)
        raise


def ingest_local_file(
    pipeline: LivecamPipeline,
    src_path: Path,
    event_id: str,
    *,
    filename_override: str | None = None,
    source_detail: str = "inbox",
    camera_hint: str | None = None,
    note: str | None = None,
    no_upload: bool = False,
) -> IngestItemOutcome:
    """Ingest an existing local file (`src_path`) into `<recordings_dir>/<event_id>/`."""
    source = Path(src_path)
    if not source.is_file():
        raise IngestError(f"Ingest source file does not exist: {source}")

    target_name = filename_override if filename_override is not None else source.name

    def _copy_reader(sink: Any) -> int:
        total = 0
        with source.open("rb") as fh:
            while chunk := fh.read(1024 * 1024):
                sink.write(chunk)
                total += len(chunk)
        return total

    return ingest_event_stream(
        pipeline=pipeline,
        event_id=event_id,
        filename=target_name,
        stream_writer=_copy_reader,
        source_detail=f"{source_detail}:{source}",
        camera_hint=camera_hint,
        note=note,
        no_upload=no_upload,
    )


def _finalize_ingested_mp4(
    pipeline: LivecamPipeline,
    event_id: str,
    final_mp4: Path,
    source_detail: str,
    camera_hint: str | None,
    note: str | None,
    no_upload: bool,
    faststart_preserved: bool,
    *,
    _holds_event_lock: bool = False,
) -> IngestItemOutcome:
    cfg = pipeline.config
    media_info = probe_media_or_stdlib(final_mp4, ffprobe_bin=cfg.capture.ffprobe_bin)

    # Second deduplication check in case faststart normalization produced an identical SHA-256
    existing_job = pipeline.queue.find_ingested_job(event_id, final_mp4.name, media_info.sha256)
    if existing_job is not None and Path(existing_job.local_path).is_file():
        return IngestItemOutcome(
            kind="video",
            event_id=event_id,
            filename=final_mp4.name,
            local_path=existing_job.local_path,
            size_bytes=existing_job.size_bytes,
            sha256=existing_job.sha256,
            deduplicated=True,
            faststart_preserved=faststart_preserved,
            job=existing_job,
        )

    detected_cam = detect_camera_from_filename(final_mp4.name)
    if detected_cam:
        camera_tag = normalize_camera_name(detected_cam)
    elif camera_hint:
        camera_tag = normalize_camera_name(camera_hint)
    else:
        camera_tag = "all"

    sei = extract_sei_telemetry(final_mp4)
    try:
        udta_tags = extract_mp4_udta_tags(final_mp4)
    except MP4FormatError:
        udta_tags = {}

    created_at = utc_now_iso()
    sidecar_json = final_mp4.with_suffix(".json")
    fcpxml_path = final_mp4.with_suffix(".fcpxml") if cfg.storage.generate_fcpxml else None

    if fcpxml_path is not None:
        fcpxml_content = build_fcpxml(
            final_mp4,
            media_info,
            vehicle=cfg.general.vehicle,
            created_at=created_at,
            camera=camera_tag,
            note=note,
        )
        write_fcpxml(fcpxml_path, fcpxml_content)

    sei_dict = sei.to_dict() if sei.has_sei else None
    sidecar_payload: dict[str, Any] = {
        "vehicle": cfg.general.vehicle,
        "vehicle_slug": cfg.general.vehicle_slug,
        "adapter": "ingest",
        "source_detail": source_detail,
        "created_at": created_at,
        "event_id": event_id,
        "camera": camera_tag,
        "filename": final_mp4.name,
        "sha256": media_info.sha256,
        "size_bytes": media_info.size_bytes,
        "duration_seconds": media_info.duration_seconds,
        "width": media_info.width,
        "height": media_info.height,
        "codec": media_info.codec,
        "fps": media_info.fps,
        "nb_frames": media_info.nb_frames,
        "has_audio": media_info.has_audio,
        "udta_tags": udta_tags,
        "has_sei": sei.has_sei,
        "sei_summary": sei_dict,
        "fcpxml_path": str(fcpxml_path) if fcpxml_path is not None else None,
        "fcpxml_remote_uri": None,
        "note": note,
        "upload_status": JobStatus.CAPTURED.value,
        "upload_backend": cfg.storage.backend,
        "attempts": 0,
        "last_error": None,
        "remote_id": None,
        "remote_uri": None,
        "uploaded_at": None,
    }
    write_sidecar(sidecar_json, sidecar_payload)

    capture_result = CaptureResult(
        media_path=final_mp4,
        sidecar_path=sidecar_json,
        media_info=media_info,
        adapter="ingest",
        source_detail=source_detail,
        vehicle=cfg.general.vehicle,
        created_at=created_at,
        note=note,
        camera=camera_tag,
        fcpxml_path=fcpxml_path,
        event_id=event_id,
        has_sei=sei.has_sei,
        sei_summary=sei_dict,
    )

    backend_name = (
        pipeline.storage_override.name
        if pipeline.storage_override is not None
        else cfg.storage.backend
    )
    job = pipeline.queue.enqueue(
        capture_result,
        backend=backend_name,
        max_attempts=cfg.storage.max_attempts,
    )
    refresh_event_multicam_fcpxml(
        pipeline, event_id, note=note, _holds_event_lock=_holds_event_lock
    )

    if not no_upload:
        job = pipeline.upload_job(job.id)

    return IngestItemOutcome(
        kind="video",
        event_id=event_id,
        filename=final_mp4.name,
        local_path=str(final_mp4),
        size_bytes=media_info.size_bytes,
        sha256=media_info.sha256,
        deduplicated=False,
        faststart_preserved=faststart_preserved,
        job=job,
    )


def _is_temp_inbox_name(name: str) -> bool:
    lower = name.lower()
    return (
        name.startswith(".")
        or name.startswith("~")
        or lower.endswith(".tmp")
        or lower.endswith(".part")
        or ".part." in lower
        or ".syncthing." in lower
    )


def _inbox_file_sort_key(path: Path) -> tuple[int, int, str]:
    lower = path.name.lower()
    if lower == "event.json":
        return (0, 0, path.name)
    cam = detect_camera_from_filename(path.name)
    if cam is not None:
        return (1, _CAMERA_ORDER.get(cam, 50), path.name)
    if lower.endswith(".mp4"):
        return (1, 80, path.name)
    return (2, 99, path.name)


def list_event_dir_ingest_files(directory: Path) -> list[Path]:
    """Return ordered ingestable files (`event.json` first, `front` second) in `directory`,
    excluding temp files and excluding Tesla's low-res `event.mp4` preview when camera MP4s exist.
    """
    candidates = [
        f
        for f in directory.iterdir()
        if f.is_file()
        and not _is_temp_inbox_name(f.name)
        and (
            f.name.lower() in ("event.json", "thumb.png")
            or f.name.lower().endswith(".mp4")
        )
    ]
    has_camera_mp4s = any(TESLA_CLIP_FILENAME_RE.fullmatch(f.name) for f in candidates)
    if has_camera_mp4s:
        candidates = [f for f in candidates if f.name.lower() != "event.mp4"]
    candidates.sort(key=_inbox_file_sort_key)
    return candidates


def scan_inbox(
    pipeline: LivecamPipeline,
    *,
    inbox_dir: Path | None = None,
    keep_inbox: bool | None = None,
    no_upload: bool = False,
) -> InboxScanSummary:
    """Scan `inbox_dir` (default `general.inbox_dir`) for dropped Pixel 11 Pro bundles/clips."""
    inbox_root = Path(inbox_dir or pipeline.config.general.inbox_dir).expanduser()
    delete_after = (
        not keep_inbox
        if keep_inbox is not None
        else bool(pipeline.config.general.delete_inbox_after_ingest)
    )
    summary = InboxScanSummary()
    if not inbox_root.is_dir():
        return summary

    inbox_lock = pipeline.state_dir / "inbox.lock"
    with flock_guard(inbox_lock):
        work_items: list[tuple[str, Path, Path | None]] = []  # (event_id, file_path, cleanup_dir)
        try:
            top_entries = sorted(inbox_root.iterdir())
        except OSError as exc:
            summary.errors.append(f"Cannot list inbox {inbox_root}: {exc}")
            return summary

        for entry in top_entries:
            if _is_temp_inbox_name(entry.name):
                continue
            if entry.is_dir():
                try:
                    ev_id = validate_event_id(entry.name)
                except ConfigError as exc:
                    summary.errors.append(f"Skipping invalid inbox directory {entry.name!r}: {exc}")
                    continue
                try:
                    sub_files = list_event_dir_ingest_files(entry)
                except OSError:
                    continue
                for f in sub_files:
                    work_items.append((ev_id, f, entry))
            elif entry.is_file() and entry.name.lower().endswith(".mp4"):
                m = TESLA_CLIP_FILENAME_RE.fullmatch(entry.name)
                raw_ev = m.group(1) if m else re.sub(r"[^A-Za-z0-9_.-]+", "_", entry.stem).strip("._") or "inbox_clip"
                ev_id = validate_event_id(raw_ev[:120])
                work_items.append((ev_id, entry, None))

        candidate_dirs_for_cleanup: set[Path] = set()
        for ev_id, file_path, parent_bundle in work_items:
            summary.scanned += 1
            lower_name = file_path.name.lower()

            # Readiness guard: never ingest an in-flight SFTP/Syncthing/FolderSync transfer!
            if lower_name == "event.json":
                try:
                    if file_path.stat().st_size <= 0:
                        summary.deferred_unready += 1
                        continue
                    parsed_ev = json.loads(file_path.read_text(encoding="utf-8"))
                    if not isinstance(parsed_ev, dict):
                        summary.deferred_unready += 1
                        continue
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    summary.deferred_unready += 1
                    continue
            elif lower_name.endswith(".mp4"):
                try:
                    if not file_path.is_file() or file_path.stat().st_size < 64:
                        summary.deferred_unready += 1
                        continue
                    # Check top-level box completeness before ingesting
                    if not is_mp4_ready(file_path):
                        # Multi-track faststart check via probe fallback only if moov+mdat complete
                        from tesla_livecam.mp4_slice import scan_top_level_boxes
                        boxes = scan_top_level_boxes(file_path)
                        btypes = {b.box_type for b in boxes}
                        if b"moov" not in btypes or b"mdat" not in btypes:
                            summary.deferred_unready += 1
                            continue
                except Exception:
                    summary.deferred_unready += 1
                    continue

            try:
                outcome = ingest_local_file(
                    pipeline=pipeline,
                    src_path=file_path,
                    event_id=ev_id,
                    source_detail="inbox",
                    no_upload=no_upload,
                )
                summary.items.append(outcome)
                if outcome.deduplicated:
                    summary.deduplicated += 1
                else:
                    summary.ingested += 1

                if delete_after:
                    try:
                        file_path.unlink(missing_ok=True)
                        if parent_bundle is not None:
                            candidate_dirs_for_cleanup.add(parent_bundle)
                    except OSError as exc:
                        logger.warning("Failed removing ingested inbox file %s: %s", file_path, exc)
            except Exception as exc:
                msg = f"{ev_id}/{file_path.name}: {exc}"
                logger.warning("Inbox ingest failed for %s", msg)
                summary.errors.append(msg)

        if delete_after:
            for bdir in candidate_dirs_for_cleanup:
                try:
                    if bdir.is_dir():
                        rem = list(bdir.iterdir())
                        if len(rem) == 1 and rem[0].is_file() and rem[0].name.lower() == "event.mp4":
                            rem[0].unlink(missing_ok=True)
                            rem = []
                        if not rem:
                            bdir.rmdir()
                except OSError:
                    pass

    return summary


def _dedupe_latest_camera_jobs(jobs: list[JobRecord]) -> list[JobRecord]:
    by_cam: dict[str, JobRecord] = {}
    extras: list[JobRecord] = []
    for job in jobs:
        if job.camera and job.camera != "all":
            if job.camera not in by_cam:
                by_cam[job.camera] = job
        else:
            extras.append(job)
    ordered = sorted(
        by_cam.values(),
        key=lambda j: (_CAMERA_ORDER.get(j.camera, 99), j.camera, j.filename),
    )
    ordered.extend(extras)
    return ordered


def build_event_payload(
    config: AppConfig,
    event_id: str,
    jobs: list[JobRecord],
) -> dict[str, Any]:
    """Assemble a JSON-ready multi-camera event summary for `GET /events` & Web Studio."""
    rec_root = Path(config.general.recordings_dir).expanduser()
    canonical_jobs = _dedupe_latest_camera_jobs(jobs)
    primary = canonical_jobs[0] if canonical_jobs else None

    event_meta = read_event_metadata(rec_root, event_id)
    if primary is not None and (not event_meta.get("city") or not event_meta.get("street")):
        sidecar_p = Path(primary.sidecar_path)
        if sidecar_p.is_file():
            try:
                sc_data = json.loads(sidecar_p.read_text(encoding="utf-8"))
                udta = sc_data.get("udta_tags") if isinstance(sc_data, dict) else None
                if isinstance(udta, dict):
                    if not event_meta.get("city") and udta.get("city"):
                        event_meta = {**event_meta, "city": udta["city"]}
                    if not event_meta.get("street") and udta.get("street"):
                        event_meta = {**event_meta, "street": udta["street"]}
            except (OSError, json.JSONDecodeError):
                pass

    cameras_dict: dict[str, dict[str, Any]] = {}
    for j in canonical_jobs:
        j_dict = j.to_dict()
        j_dict["media_url"] = f"/media/{j.id}"
        if j.fcpxml_path:
            j_dict["fcpxml_url"] = f"/fcpxml/{j.id}"
        cameras_dict[j.camera if j.camera != "all" else j.id] = j_dict

    sei_job = next((j for j in canonical_jobs if j.has_sei and j.sei_summary), None)
    ev_fcpxml = rec_root / event_id / f"{event_id}.fcpxml"

    return {
        "event_id": event_id,
        "created_at": min((j.created_at for j in canonical_jobs), default=utc_now_iso()),
        "updated_at": max((j.updated_at for j in canonical_jobs), default=utc_now_iso()),
        "camera_count": len(canonical_jobs),
        "available_cameras": [j.camera for j in canonical_jobs],
        "duration_seconds": primary.duration_seconds if primary is not None else 0.0,
        "total_size_bytes": sum(j.size_bytes for j in canonical_jobs),
        "event_meta": event_meta,
        "has_sei": sei_job is not None,
        "sei_summary": sei_job.sei_summary if sei_job is not None else None,
        "event_fcpxml_url": f"/events/{event_id}/fcpxml" if ev_fcpxml.is_file() else None,
        "cameras": cameras_dict,
        "jobs": [j.to_dict() for j in canonical_jobs],
    }


def list_events_payload(pipeline: LivecamPipeline, limit: int = 50) -> list[dict[str, Any]]:
    """Return newest-first multi-camera event summaries."""
    grouped = pipeline.queue.list_events_grouped(limit=limit)
    return [build_event_payload(pipeline.config, eid, ejobs) for eid, ejobs in grouped]


def get_event_payload(pipeline: LivecamPipeline, event_id: str) -> dict[str, Any] | None:
    """Return a single multi-camera event summary by `event_id`, or None if unknown."""
    clean_id = validate_event_id(event_id)
    jobs = pipeline.queue.list_event_jobs(clean_id)
    if not jobs:
        return None
    return build_event_payload(pipeline.config, clean_id, jobs)


def _validate_trim_bounds(
    start_seconds: float,
    end_seconds: float,
    clip_duration: float,
) -> tuple[float, float]:
    if isinstance(start_seconds, bool) or not isinstance(start_seconds, (int, float)):
        raise ConfigError("start_seconds must be a number")
    if isinstance(end_seconds, bool) or not isinstance(end_seconds, (int, float)):
        raise ConfigError("end_seconds must be a number")
    s_val = float(start_seconds)
    e_val = float(end_seconds)
    if s_val < 0.0:
        raise ConfigError(f"start_seconds must be >= 0 (got {s_val})")
    if e_val <= s_val:
        raise ConfigError(f"end_seconds ({e_val}) must be > start_seconds ({s_val})")
    if clip_duration > 0 and s_val >= clip_duration:
        raise ConfigError(
            f"start_seconds ({s_val}) must be < clip duration ({clip_duration:.3f}s)"
        )
    clamped_end = min(e_val, clip_duration) if clip_duration > 0 else e_val
    if clamped_end <= s_val:
        raise ConfigError("Trim window has zero duration after clamping to clip length")
    return s_val, clamped_end


def _ffmpeg_stream_copy_trim(
    src_path: Path,
    dst_path: Path,
    start_seconds: float,
    end_seconds: float,
    ffmpeg_bin: str = "ffmpeg",
) -> None:
    ffmpeg = resolve_binary(ffmpeg_bin, "Install ffmpeg to trim multi-track audio+video clips.")
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    part = dst_path.with_name(
        f".{dst_path.name}.trim.{os.getpid()}.{uuid.uuid4().hex[:8]}.part.mp4"
    )
    cmd = [
        ffmpeg,
        "-y",
        "-v",
        "error",
        "-ss",
        f"{start_seconds:.6f}",
        "-to",
        f"{end_seconds:.6f}",
        "-i",
        str(src_path),
        "-map",
        "0:v:0",
        "-map",
        "0:a?",
        "-c",
        "copy",
        "-movflags",
        "+faststart",
        str(part),
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=False)
        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}"
            raise CaptureError(f"ffmpeg lossless trim failed: {detail}")
        if not part.is_file() or part.stat().st_size <= 0:
            raise MediaValidationError("ffmpeg lossless trim produced empty output")
        os.replace(part, dst_path)
    finally:
        part.unlink(missing_ok=True)


def trim_single_job(
    pipeline: LivecamPipeline,
    job_id: str,
    start_seconds: float,
    end_seconds: float,
    *,
    note: str | None = None,
    no_upload: bool = False,
) -> dict[str, Any]:
    """Losslessly trim a single queued job `[start_seconds, end_seconds]` (+faststart, SEI-preserving)."""
    job = pipeline.queue.get_job(job_id)
    if job is None:
        raise QueueError(f"Job not found: {job_id}")

    src_path = Path(job.local_path)
    if not src_path.is_file():
        raise MediaValidationError(f"Source media file missing on disk: {src_path}")

    s_sec, e_sec = _validate_trim_bounds(start_seconds, end_seconds, job.duration_seconds)
    cfg = pipeline.config
    rec_root = Path(cfg.general.recordings_dir).expanduser()
    rec_root.mkdir(parents=True, exist_ok=True)

    now_dt = datetime.now(timezone.utc)
    created_at = format_iso_utc(now_dt)

    if job.event_id:
        new_ev_id = _next_trim_event_id(pipeline, job.event_id, s_sec, e_sec)
        ev_dir = rec_root / new_ev_id
        ev_dir.mkdir(parents=True, exist_ok=True)
        m = TESLA_CLIP_FILENAME_RE.fullmatch(job.filename)
        if m:
            base_dt = datetime.strptime(m.group(1), "%Y-%m-%d_%H-%M-%S")
            new_stamp = (base_dt + timedelta(seconds=int(round(s_sec)))).strftime("%Y-%m-%d_%H-%M-%S")
            out_mp4 = ev_dir / f"{new_stamp}-{m.group(2)}.mp4"
        else:
            out_mp4 = ev_dir / job.filename
        sidecar_json = out_mp4.with_suffix(".json")
        src_ev_json = src_path.parent / "event.json"
        if src_ev_json.is_file():
            (ev_dir / "event.json").write_bytes(src_ev_json.read_bytes())
    else:
        new_ev_id = None
        base_mp4, sidecar_json = build_recording_paths(
            rec_root, f"{cfg.general.vehicle_slug}_trim", ts=now_dt
        )
        out_mp4 = base_mp4

    actual_in = s_sec
    actual_out = e_sec
    try:
        parsed_seg = parse_mp4_segment(src_path)
    except MP4FormatError:
        parsed_seg = None

    if parsed_seg is not None and parsed_seg.num_tracks == 1:
        s_res = slice_mp4_gop(src_path, out_mp4, start_seconds=s_sec, end_seconds=e_sec)
        actual_in = s_res.actual_start_seconds
        actual_out = s_res.actual_end_seconds
    else:
        _ffmpeg_stream_copy_trim(
            src_path, out_mp4, s_sec, e_sec, ffmpeg_bin=cfg.capture.ffmpeg_bin
        )

    media_info = probe_media_or_stdlib(out_mp4, ffprobe_bin=cfg.capture.ffprobe_bin)
    sei = extract_sei_telemetry(out_mp4)
    sei_dict = sei.to_dict() if sei.has_sei else None
    try:
        udta_tags = extract_mp4_udta_tags(out_mp4)
    except MP4FormatError:
        udta_tags = {}

    trim_note = note if (note is not None and note.strip()) else f"Trimmed [{actual_in:.2f}s..{actual_out:.2f}s] from {job.filename}"
    fcpxml_path = out_mp4.with_suffix(".fcpxml") if cfg.storage.generate_fcpxml else None
    if fcpxml_path is not None:
        fcpxml_text = build_fcpxml(
            out_mp4,
            media_info,
            vehicle=cfg.general.vehicle,
            created_at=created_at,
            camera=job.camera,
            note=trim_note,
        )
        write_fcpxml(fcpxml_path, fcpxml_text)

    write_sidecar(
        sidecar_json,
        {
            "vehicle": cfg.general.vehicle,
            "vehicle_slug": cfg.general.vehicle_slug,
            "adapter": "trim",
            "source_detail": f"trim:job:{job.id}",
            "created_at": created_at,
            "event_id": new_ev_id,
            "camera": job.camera,
            "filename": out_mp4.name,
            "sha256": media_info.sha256,
            "size_bytes": media_info.size_bytes,
            "duration_seconds": media_info.duration_seconds,
            "width": media_info.width,
            "height": media_info.height,
            "codec": media_info.codec,
            "fps": media_info.fps,
            "nb_frames": media_info.nb_frames,
            "has_audio": media_info.has_audio,
            "udta_tags": udta_tags,
            "has_sei": sei.has_sei,
            "sei_summary": sei_dict,
            "trim_source_job_id": job.id,
            "trim_start_seconds": actual_in,
            "trim_end_seconds": actual_out,
            "fcpxml_path": str(fcpxml_path) if fcpxml_path is not None else None,
            "fcpxml_remote_uri": None,
            "note": trim_note,
            "upload_status": JobStatus.CAPTURED.value,
            "upload_backend": cfg.storage.backend,
            "attempts": 0,
            "last_error": None,
            "remote_id": None,
            "remote_uri": None,
            "uploaded_at": None,
        },
    )

    cap = CaptureResult(
        media_path=out_mp4,
        sidecar_path=sidecar_json,
        media_info=media_info,
        adapter="trim",
        source_detail=f"trim:job:{job.id}",
        vehicle=cfg.general.vehicle,
        created_at=created_at,
        note=trim_note,
        camera=job.camera,
        fcpxml_path=fcpxml_path,
        event_id=new_ev_id,
        has_sei=sei.has_sei,
        sei_summary=sei_dict,
    )
    backend_name = (
        pipeline.storage_override.name
        if pipeline.storage_override is not None
        else cfg.storage.backend
    )
    trimmed_job = pipeline.queue.enqueue(
        cap,
        backend=backend_name,
        max_attempts=cfg.storage.max_attempts,
    )
    if new_ev_id:
        refresh_event_multicam_fcpxml(pipeline, new_ev_id, note=trim_note)
    if not no_upload:
        trimmed_job = pipeline.upload_job(trimmed_job.id)

    return {
        "job": trimmed_job.to_dict(),
        "source_job_id": job.id,
        "event_id": new_ev_id,
        "actual_start_seconds": actual_in,
        "actual_end_seconds": actual_out,
        "fcpxml_url": f"/fcpxml/{trimmed_job.id}" if trimmed_job.fcpxml_path else None,
    }


def _next_trim_event_id(
    pipeline: LivecamPipeline,
    base_event_id: str,
    start_sec: float,
    end_sec: float,
) -> str:
    rec_root = Path(pipeline.config.general.recordings_dir).expanduser()
    rec_root.mkdir(parents=True, exist_ok=True)
    tag = f"trim_{int(round(start_sec))}s-{int(round(end_sec))}s"
    stem = f"{base_event_id[:96]}_{tag}"
    with flock_guard(pipeline.state_dir / "trim_id.lock"):
        cand = validate_event_id(stem)
        if not (rec_root / cand).exists() and not pipeline.queue.list_event_jobs(cand):
            (rec_root / cand).mkdir(parents=True, exist_ok=False)
            return cand
        idx = 2
        while True:
            numbered = validate_event_id(f"{stem}_{idx}")
            if not (rec_root / numbered).exists() and not pipeline.queue.list_event_jobs(numbered):
                (rec_root / numbered).mkdir(parents=True, exist_ok=False)
                return numbered
            idx += 1


def trim_event_bundle(
    pipeline: LivecamPipeline,
    event_id: str,
    start_seconds: float,
    end_seconds: float,
    *,
    cameras: list[str] | None = None,
    note: str | None = None,
    no_upload: bool = False,
) -> dict[str, Any]:
    """Losslessly trim a synchronized multi-camera event `[start_seconds, end_seconds]` across all selected angles."""
    clean_ev_id = validate_event_id(event_id)
    all_jobs = _dedupe_latest_camera_jobs(pipeline.queue.list_event_jobs(clean_ev_id))
    if not all_jobs:
        raise QueueError(f"Event not found: {clean_ev_id}")

    if cameras is not None:
        if not isinstance(cameras, list) or not cameras:
            raise ConfigError("'cameras' filter must be a non-empty list of camera names")
        normalized_filter = {normalize_camera_name(c) for c in cameras}
        selected_jobs = [j for j in all_jobs if j.camera in normalized_filter]
        if not selected_jobs:
            raise ConfigError(
                f"None of requested cameras {sorted(normalized_filter)} exist in event {clean_ev_id}"
            )
    else:
        selected_jobs = all_jobs

    primary_job = selected_jobs[0]
    s_sec, e_sec = _validate_trim_bounds(start_seconds, end_seconds, primary_job.duration_seconds)

    for j in selected_jobs:
        if not Path(j.local_path).is_file():
            raise MediaValidationError(f"Source camera clip missing on disk: {j.local_path}")

    cfg = pipeline.config
    rec_root = Path(cfg.general.recordings_dir).expanduser()
    new_ev_id = _next_trim_event_id(pipeline, clean_ev_id, s_sec, e_sec)
    out_ev_dir = rec_root / new_ev_id
    out_ev_dir.mkdir(parents=True, exist_ok=True)

    # Copy event.json if present on the source event
    src_ev_json = rec_root / clean_ev_id / "event.json"
    if not src_ev_json.is_file():
        alt_ev_json = Path(primary_job.local_path).parent / "event.json"
        if alt_ev_json.is_file():
            src_ev_json = alt_ev_json
    if src_ev_json.is_file():
        dst_ev_json = out_ev_dir / "event.json"
        dst_ev_json.write_bytes(src_ev_json.read_bytes())
        _mirror_metadata_to_local_dir(
            cfg, new_ev_id, dst_ev_json, upload_lock_path=pipeline.upload_lock_path
        )

    # Slice primary camera FIRST to lock exact GOP timestamps & canonical filename prefix!
    p_src = Path(primary_job.local_path)
    p_match = TESLA_CLIP_FILENAME_RE.fullmatch(primary_job.filename)
    p_base_dt = (
        datetime.strptime(p_match.group(1), "%Y-%m-%d_%H-%M-%S")
        if p_match
        else datetime.now(timezone.utc).replace(tzinfo=None)
    )

    p_seg = parse_mp4_segment(p_src)
    tmp_primary_out = out_ev_dir / f".primary.{os.getpid()}.{uuid.uuid4().hex[:8]}.mp4"
    if p_seg.num_tracks == 1:
        p_slice = slice_mp4_gop(p_src, tmp_primary_out, start_seconds=s_sec, end_seconds=e_sec)
        actual_in = p_slice.actual_start_seconds
        actual_out = p_slice.actual_end_seconds
    else:
        _ffmpeg_stream_copy_trim(p_src, tmp_primary_out, s_sec, e_sec, ffmpeg_bin=cfg.capture.ffmpeg_bin)
        actual_in = s_sec
        actual_out = e_sec

    clip_stamp = (p_base_dt + timedelta(seconds=int(round(actual_in)))).strftime("%Y-%m-%d_%H-%M-%S")
    p_cam_slug = primary_job.camera if primary_job.camera != "all" else "front"
    p_final_mp4 = out_ev_dir / f"{clip_stamp}-{p_cam_slug}.mp4"
    os.replace(tmp_primary_out, p_final_mp4)

    trim_note = (
        note.strip()
        if (note is not None and note.strip())
        else f"Trimmed [{actual_in:.2f}s..{actual_out:.2f}s] from {clean_ev_id}"
    )

    enqueued_jobs: list[JobRecord] = []
    p_outcome = _finalize_ingested_mp4(
        pipeline=pipeline,
        event_id=new_ev_id,
        final_mp4=p_final_mp4,
        source_detail=f"trim:event:{clean_ev_id}:{primary_job.id}",
        camera_hint=primary_job.camera,
        note=trim_note,
        no_upload=True,  # upload after all cameras & multicam FCPXML are written!
        faststart_preserved=True,
    )
    if p_outcome.job is not None:
        enqueued_jobs.append(p_outcome.job)

    # Slice remaining secondary cameras snapped to primary's exact `(actual_in, actual_out)`!
    for idx, sec_job in enumerate(selected_jobs[1:], start=1):
        sec_src = Path(sec_job.local_path)
        sec_cam_slug = sec_job.camera if sec_job.camera != "all" else f"cam{idx}"
        sec_final_mp4 = out_ev_dir / f"{clip_stamp}-{sec_cam_slug}.mp4"
        sec_seg = parse_mp4_segment(sec_src)
        if sec_seg.num_tracks == 1:
            slice_mp4_gop(
                sec_src,
                sec_final_mp4,
                start_seconds=actual_in,
                end_seconds=actual_out,
                snap_nearest_start=True,
                snap_nearest_end=True,
            )
        else:
            _ffmpeg_stream_copy_trim(
                sec_src,
                sec_final_mp4,
                actual_in,
                actual_out,
                ffmpeg_bin=cfg.capture.ffmpeg_bin,
            )

        sec_outcome = _finalize_ingested_mp4(
            pipeline=pipeline,
            event_id=new_ev_id,
            final_mp4=sec_final_mp4,
            source_detail=f"trim:event:{clean_ev_id}:{sec_job.id}",
            camera_hint=sec_job.camera,
            note=trim_note,
            no_upload=True,
            faststart_preserved=True,
        )
        if sec_outcome.job is not None:
            enqueued_jobs.append(sec_outcome.job)

    ev_fcpxml = refresh_event_multicam_fcpxml(pipeline, new_ev_id, note=trim_note)

    uploaded_jobs: list[JobRecord] = []
    if no_upload:
        uploaded_jobs = enqueued_jobs
    else:
        for j in enqueued_jobs:
            uploaded_jobs.append(pipeline.upload_job(j.id))

    event_summary = build_event_payload(cfg, new_ev_id, uploaded_jobs)
    return {
        "event_id": new_ev_id,
        "source_event_id": clean_ev_id,
        "actual_start_seconds": actual_in,
        "actual_end_seconds": actual_out,
        "event_fcpxml_path": str(ev_fcpxml) if ev_fcpxml is not None else None,
        "event_fcpxml_url": f"/events/{new_ev_id}/fcpxml" if ev_fcpxml is not None else None,
        "event": event_summary,
        "jobs": [j.to_dict() for j in uploaded_jobs],
    }
