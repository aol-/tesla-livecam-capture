"""Media hashing, naming, normalization, ffprobe validation, and atomic JSON sidecars."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from tesla_livecam.errors import AdapterUnavailableError, CaptureError, ConfigError, MediaValidationError
from tesla_livecam.models import JobRecord, MediaInfo

VEHICLE_SLUG_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def resolve_binary(bin_name: str, install_hint: str) -> str:
    """Resolve an executable path or command on PATH, raising AdapterUnavailableError if missing."""
    candidate = bin_name.strip()
    if not candidate:
        raise AdapterUnavailableError(f"Missing required executable. {install_hint}")
    if "/" in candidate or Path(candidate).is_absolute():
        path = Path(candidate)
        if path.is_file() and os.access(path, os.X_OK):
            return str(path)
        raise AdapterUnavailableError(f"Required executable not found or not executable: {candidate}. {install_hint}")
    resolved = shutil.which(candidate)
    if not resolved:
        raise AdapterUnavailableError(f"Required executable {candidate!r} not found on PATH. {install_hint}")
    return resolved


def compute_sha256(path: Path) -> str:
    """Compute hex SHA-256 digest of a file using 1 MiB chunked reads."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def build_recording_paths(
    recordings_dir: Path,
    vehicle_slug: str,
    ts: datetime | None = None,
) -> tuple[Path, Path]:
    """Generate collision-safe (mp4_path, json_path) in recordings_dir."""
    if not VEHICLE_SLUG_RE.fullmatch(vehicle_slug):
        raise ConfigError(
            f"vehicle_slug must match ^[A-Za-z0-9_-]+$ (got {vehicle_slug!r})"
        )
    dt = ts if ts is not None else datetime.now(timezone.utc)
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc)
    stamp = dt.strftime("%Y-%m-%d_%H-%M-%S")
    base_stem = f"{stamp}_{vehicle_slug}_livecam"

    directory = Path(recordings_dir)
    mp4_path = directory / f"{base_stem}.mp4"
    json_path = directory / f"{base_stem}.json"
    if not mp4_path.exists() and not json_path.exists():
        return mp4_path, json_path

    index = 1
    while True:
        candidate_stem = f"{base_stem}_{index:02d}"
        mp4_path = directory / f"{candidate_stem}.mp4"
        json_path = directory / f"{candidate_stem}.json"
        if not mp4_path.exists() and not json_path.exists():
            return mp4_path, json_path
        index += 1


def _parse_rate(raw_rate: Any) -> float:
    if raw_rate is None:
        return 0.0
    text = str(raw_rate).strip()
    if not text or text == "0/0":
        return 0.0
    if "/" in text:
        num_str, den_str = text.split("/", 1)
        try:
            num = float(num_str)
            den = float(den_str)
        except ValueError:
            return 0.0
        if den == 0.0:
            return 0.0
        return round(num / den, 4)
    try:
        return round(float(text), 4)
    except ValueError:
        return 0.0


def _parse_positive_float(raw: Any) -> float | None:
    if raw is None:
        return None
    text = str(raw).strip()
    if not text or text.upper() == "N/A":
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    return value


def probe_media(
    path: Path,
    ffprobe_bin: str = "ffprobe",
    timeout_seconds: int = 15,
) -> MediaInfo:
    """Inspect a media file with ffprobe and validate non-empty playable video metadata."""
    target = Path(path)
    if not target.is_file():
        raise MediaValidationError(f"Media file does not exist: {target}")
    size_bytes = target.stat().st_size
    if size_bytes <= 0:
        raise MediaValidationError(f"Media file is empty (0 bytes): {target}")

    ffprobe = resolve_binary(ffprobe_bin, "Install ffmpeg/ffprobe.")
    cmd = [
        ffprobe,
        "-v",
        "error",
        "-show_format",
        "-show_streams",
        "-of",
        "json",
        str(target),
    ]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise MediaValidationError(f"ffprobe timed out inspecting {target}") from exc
    except OSError as exc:
        raise AdapterUnavailableError(f"Failed to execute ffprobe ({ffprobe}): {exc}") from exc

    if proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
        raise MediaValidationError(f"ffprobe failed on {target}: {detail}")

    try:
        payload = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise MediaValidationError(f"ffprobe returned invalid JSON for {target}: {exc}") from exc

    if not isinstance(payload, dict):
        raise MediaValidationError(f"ffprobe returned unexpected payload for {target}")

    streams = payload.get("streams")
    if not isinstance(streams, list):
        raise MediaValidationError(f"ffprobe output missing streams for {target}")

    video_stream: dict[str, Any] | None = None
    for stream in streams:
        if isinstance(stream, dict) and stream.get("codec_type") == "video":
            video_stream = stream
            break
    if video_stream is None:
        raise MediaValidationError(f"No video stream found in {target}")

    try:
        width = int(video_stream.get("width") or 0)
        height = int(video_stream.get("height") or 0)
    except (TypeError, ValueError) as exc:
        raise MediaValidationError(f"Invalid video dimensions in {target}") from exc
    if width <= 0 or height <= 0:
        raise MediaValidationError(f"Invalid video dimensions {width}x{height} in {target}")

    format_section = payload.get("format")
    format_duration = (
        _parse_positive_float(format_section.get("duration"))
        if isinstance(format_section, dict)
        else None
    )
    stream_duration = _parse_positive_float(video_stream.get("duration"))
    duration = stream_duration if (stream_duration is not None and stream_duration > 0) else format_duration
    if duration is None or duration <= 0.0:
        raise MediaValidationError(f"Media file {target} has non-positive or missing duration")

    nb_frames_raw = video_stream.get("nb_frames")
    nb_frames = 0
    if nb_frames_raw is not None:
        nb_frames_str = str(nb_frames_raw).strip()
        if nb_frames_str and nb_frames_str.upper() != "N/A":
            try:
                nb_frames = int(nb_frames_str)
            except ValueError:
                nb_frames = 0
            else:
                if nb_frames <= 0:
                    raise MediaValidationError(
                        f"Media file {target} reports invalid frame count nb_frames={nb_frames}"
                    )

    fps = _parse_rate(video_stream.get("avg_frame_rate")) or _parse_rate(video_stream.get("r_frame_rate"))
    codec = str(video_stream.get("codec_name") or "unknown")
    sha256 = compute_sha256(target)

    return MediaInfo(
        path=target,
        size_bytes=size_bytes,
        sha256=sha256,
        duration_seconds=duration,
        width=width,
        height=height,
        codec=codec,
        fps=fps,
        nb_frames=nb_frames,
    )


def normalize_to_faststart(
    raw_path: Path,
    final_path: Path,
    ffmpeg_bin: str = "ffmpeg",
    video_filter: str = "",
    reencode: bool = False,
    timeout_seconds: int = 120,
) -> None:
    """Remux or transcode raw_path into final_path with -movflags +faststart atomically."""
    src = Path(raw_path)
    dst = Path(final_path)
    if not src.is_file() or src.stat().st_size <= 0:
        raise MediaValidationError(f"Raw capture file is missing or empty: {src}")

    ffmpeg = resolve_binary(ffmpeg_bin, "Install ffmpeg.")
    dst.parent.mkdir(parents=True, exist_ok=True)
    remux_part = dst.with_name(f"{dst.name}.remux.part.mp4")

    vf = video_filter.strip()
    cmd = [ffmpeg, "-y", "-v", "error", "-i", str(src)]
    if vf:
        cmd.extend(["-vf", vf])
    if reencode or vf:
        cmd.extend(["-c:v", "libx264", "-pix_fmt", "yuv420p", "-preset", "veryfast", "-an"])
    else:
        cmd.extend(["-c:v", "copy", "-an"])
    cmd.extend(["-movflags", "+faststart", str(remux_part)])

    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            check=False,
        )
        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
            raise CaptureError(f"ffmpeg faststart normalization failed: {detail}")
        if not remux_part.is_file() or remux_part.stat().st_size <= 0:
            raise MediaValidationError(f"ffmpeg produced empty normalized file: {remux_part}")
        os.replace(remux_part, dst)
    except subprocess.TimeoutExpired as exc:
        raise CaptureError(f"ffmpeg faststart normalization timed out after {timeout_seconds}s") from exc
    except OSError as exc:
        raise CaptureError(f"ffmpeg normalization failed due to OS error: {exc}") from exc
    finally:
        remux_part.unlink(missing_ok=True)


def write_sidecar(sidecar_path: Path, payload: dict[str, Any]) -> None:
    """Atomically write a JSON sidecar using temp file + fsync + os.replace."""
    target = Path(sidecar_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(f"{target.name}.tmp")
    encoded = json.dumps(payload, indent=2) + "\n"
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
    finally:
        tmp_path.unlink(missing_ok=True)


def update_sidecar_from_job(job: JobRecord) -> None:
    """Read-merge-write job upload state into an existing JSON sidecar (no-op if missing)."""
    sidecar = Path(job.sidecar_path)
    if not sidecar.is_file():
        return
    try:
        raw = sidecar.read_text(encoding="utf-8")
        existing = json.loads(raw)
    except (OSError, json.JSONDecodeError) as exc:
        raise MediaValidationError(f"Failed to read existing sidecar {sidecar}: {exc}") from exc

    if not isinstance(existing, dict):
        raise MediaValidationError(f"Sidecar {sidecar} does not contain a JSON object")

    merged = dict(existing)
    merged.update(
        {
            "job_id": job.id,
            "upload_status": job.status,
            "upload_backend": job.backend,
            "attempts": job.attempt_count,
            "last_error": job.last_error,
            "remote_id": job.remote_id,
            "remote_uri": job.remote_uri,
            "uploaded_at": job.uploaded_at,
            "nb_frames": job.nb_frames,
        }
    )
    write_sidecar(sidecar, merged)
