"""Media hashing, naming, normalization, ffprobe validation, FCPXML, and atomic JSON sidecars."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import uuid
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path
from typing import Any
from xml.sax.saxutils import quoteattr

from tesla_livecam.errors import AdapterUnavailableError, CaptureError, ConfigError, MediaValidationError
from tesla_livecam.models import JobRecord, MediaInfo
from tesla_livecam.mp4_slice import fsync_directory, parse_mp4_segment

VEHICLE_SLUG_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_FCPXML_AUDIO_RATE_MAP: dict[int, str] = {
    32000: "32k",
    44100: "44.1k",
    48000: "48k",
    88200: "88.2k",
    96000: "96k",
    176400: "176.4k",
    192000: "192k",
}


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
    fcpxml_path = directory / f"{base_stem}.fcpxml"
    if not mp4_path.exists() and not json_path.exists() and not fcpxml_path.exists():
        return mp4_path, json_path

    index = 1
    while True:
        candidate_stem = f"{base_stem}_{index:02d}"
        mp4_path = directory / f"{candidate_stem}.mp4"
        json_path = directory / f"{candidate_stem}.json"
        fcpxml_path = directory / f"{candidate_stem}.fcpxml"
        if not mp4_path.exists() and not json_path.exists() and not fcpxml_path.exists():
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
    audio_stream: dict[str, Any] | None = None
    for stream in streams:
        if not isinstance(stream, dict):
            continue
        codec_type = stream.get("codec_type")
        if codec_type == "video" and video_stream is None:
            video_stream = stream
        elif codec_type == "audio" and audio_stream is None:
            audio_stream = stream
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

    has_audio = audio_stream is not None
    audio_codec: str | None = None
    audio_sample_rate: int | None = None
    audio_channels: int | None = None
    if audio_stream is not None:
        audio_codec = str(audio_stream.get("codec_name") or "unknown")
        raw_sr = audio_stream.get("sample_rate")
        if raw_sr is not None and not isinstance(raw_sr, bool):
            try:
                sr_val = int(str(raw_sr).strip())
            except ValueError:
                sr_val = 0
            if sr_val > 0:
                audio_sample_rate = sr_val
        raw_ch = audio_stream.get("channels")
        if raw_ch is not None and not isinstance(raw_ch, bool):
            try:
                ch_val = int(raw_ch)
            except (TypeError, ValueError):
                ch_val = 0
            if ch_val > 0:
                audio_channels = ch_val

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
        has_audio=has_audio,
        audio_codec=audio_codec,
        audio_sample_rate=audio_sample_rate,
        audio_channels=audio_channels,
    )


def probe_media_or_stdlib(
    path: Path,
    ffprobe_bin: str = "ffprobe",
    timeout_seconds: int = 15,
) -> MediaInfo:
    """Inspect an MP4 with `ffprobe` when installed, falling back to pure-Python box parsing."""
    try:
        return probe_media(path, ffprobe_bin=ffprobe_bin, timeout_seconds=timeout_seconds)
    except AdapterUnavailableError:
        target = Path(path)
        seg = parse_mp4_segment(target)
        if seg.duration_seconds <= 0.0 or seg.sample_count <= 0:
            raise MediaValidationError(f"MP4 file has zero duration or frames: {target}") from None
        codec_name = "h264" if seg.codec == "avc1" else ("hevc" if seg.codec in ("hvc1", "hev1") else seg.codec)
        return MediaInfo(
            path=target,
            size_bytes=seg.file_size,
            sha256=compute_sha256(target),
            duration_seconds=round(seg.duration_seconds, 6),
            width=seg.width,
            height=seg.height,
            codec=codec_name,
            fps=seg.fps,
            nb_frames=seg.sample_count,
            has_audio=False,
        )


def normalize_to_faststart(
    raw_path: Path,
    final_path: Path,
    ffmpeg_bin: str = "ffmpeg",
    video_filter: str = "",
    reencode: bool = False,
    keep_audio: bool = True,
    metadata: dict[str, str] | None = None,
    timeout_seconds: int = 120,
) -> None:
    """Remux or transcode raw_path into final_path with -movflags +faststart atomically."""
    src = Path(raw_path)
    dst = Path(final_path)
    if not src.is_file() or src.stat().st_size <= 0:
        raise MediaValidationError(f"Raw capture file is missing or empty: {src}")

    ffmpeg = resolve_binary(ffmpeg_bin, "Install ffmpeg.")
    dst.parent.mkdir(parents=True, exist_ok=True)
    remux_part = dst.with_name(
        f".{dst.name}.remux.{os.getpid()}.{uuid.uuid4().hex[:8]}.part.mp4"
    )

    vf = video_filter.strip()
    cmd = [ffmpeg, "-y", "-v", "error", "-i", str(src), "-map", "0:v:0"]
    if keep_audio:
        cmd.extend(["-map", "0:a?"])
    if vf:
        cmd.extend(["-vf", vf])
    if reencode or vf:
        cmd.extend(["-c:v", "libx264", "-pix_fmt", "yuv420p", "-preset", "veryfast"])
    else:
        cmd.extend(["-c:v", "copy"])
    if keep_audio:
        cmd.extend(["-c:a", "aac", "-b:a", "128k"])
    else:
        cmd.append("-an")
    if metadata:
        for key, val in metadata.items():
            if val:
                cmd.extend(["-metadata", f"{key}={val}"])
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
        with remux_part.open("rb") as sync_fh:
            os.fsync(sync_fh.fileno())
        os.replace(remux_part, dst)
        fsync_directory(dst.parent)
    except subprocess.TimeoutExpired as exc:
        raise CaptureError(f"ffmpeg faststart normalization timed out after {timeout_seconds}s") from exc
    except OSError as exc:
        raise CaptureError(f"ffmpeg normalization failed due to OS error: {exc}") from exc
    finally:
        remux_part.unlink(missing_ok=True)


def _format_fcpxml_duration(seconds: float) -> str:
    dur_frac = Fraction(max(seconds, 0.001)).limit_denominator(1000)
    if dur_frac.denominator == 1:
        return f"{dur_frac.numerator}s"
    return f"{dur_frac.numerator}/{dur_frac.denominator}s"


def build_fcpxml(
    media_path: Path,
    media_info: MediaInfo,
    vehicle: str,
    created_at: str,
    camera: str = "all",
    note: str | None = None,
) -> str:
    """Build an FCPXML v1.10 clip/marker sidecar for direct NLE import."""
    resolved_media = Path(media_path).resolve()
    stem = resolved_media.stem
    media_uri = resolved_media.as_uri()

    fps_val = media_info.fps if media_info.fps > 0 else 30.0
    fps_frac = Fraction(fps_val).limit_denominator(1001)
    frame_dur = Fraction(fps_frac.denominator, fps_frac.numerator)
    frame_dur_str = f"{frame_dur.numerator}/{frame_dur.denominator}s"
    dur_str = _format_fcpxml_duration(media_info.duration_seconds)

    audio_attrs = ['hasAudio="1"', 'audioSources="1"'] if media_info.has_audio else ['hasAudio="0"']
    if media_info.has_audio:
        if media_info.audio_channels is not None and media_info.audio_channels > 0:
            audio_attrs.append(f'audioChannels={quoteattr(str(media_info.audio_channels))}')
        if media_info.audio_sample_rate is not None:
            mapped_rate = _FCPXML_AUDIO_RATE_MAP.get(media_info.audio_sample_rate)
            if mapped_rate is not None:
                audio_attrs.append(f'audioRate={quoteattr(mapped_rate)}')
    audio_attr_str = " ".join(audio_attrs)

    note_clean = note.strip() if note else ""
    marker_title = f"Live-Cam ({camera}): {note_clean[:60]}" if note_clean else f"Live-Cam ({camera})"
    marker_note = note_clean if note_clean else f"Captured {created_at}"

    keywords = [
        f'            <keyword start="0s" duration={quoteattr(dur_str)} value={quoteattr(vehicle)}/>',
        f'            <keyword start="0s" duration={quoteattr(dur_str)} value={quoteattr(f"camera:{camera}")}/>',
    ]
    if note_clean:
        keywords.append(
            f'            <keyword start="0s" duration={quoteattr(dur_str)} value="note"/>'
        )
    keywords_block = "\n".join(keywords)

    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        "<!DOCTYPE fcpxml>",
        '<fcpxml version="1.10">',
        "  <resources>",
        (
            f'    <format id="r1" name="FFVideoFormatRateUndefined" '
            f'frameDuration={quoteattr(frame_dur_str)} '
            f'width={quoteattr(str(media_info.width))} '
            f'height={quoteattr(str(media_info.height))}/>'
        ),
        (
            f'    <asset id="r2" name={quoteattr(stem)} start="0s" '
            f'duration={quoteattr(dur_str)} hasVideo="1" {audio_attr_str} format="r1">'
        ),
        f'      <media-rep kind="original-media" src={quoteattr(media_uri)}/>',
        "    </asset>",
        "  </resources>",
        "  <library>",
        f'    <event name={quoteattr(f"Tesla Live-Cam - {vehicle}")}>',
        f'      <project name={quoteattr(stem)}>',
        f'        <sequence format="r1" duration={quoteattr(dur_str)} tcStart="0s" tcFormat="NDF">',
        "          <spine>",
        (
            f'            <asset-clip ref="r2" offset="0s" name={quoteattr(stem)} '
            f'duration={quoteattr(dur_str)} start="0s" tcFormat="NDF">'
        ),
        (
            f'              <marker start="0s" duration={quoteattr(frame_dur_str)} '
            f'value={quoteattr(marker_title)} note={quoteattr(marker_note)}/>'
        ),
        keywords_block,
        "            </asset-clip>",
        "          </spine>",
        "        </sequence>",
        "      </project>",
        "    </event>",
        "  </library>",
        "</fcpxml>",
        "",
    ]
    return "\n".join(lines)


def build_multicam_fcpxml(
    event_id: str,
    jobs: list[JobRecord],
    vehicle: str,
    event_meta: dict[str, Any] | None = None,
    note: str | None = None,
) -> str:
    """Build a synchronized multi-camera FCPXML v1.10 timeline stacking all camera angles."""
    if not jobs:
        raise MediaValidationError(f"Cannot build multicam FCPXML for empty event {event_id}")

    primary = jobs[0]
    primary_fps = primary.fps if primary.fps > 0 else 30.0
    p_fps_frac = Fraction(primary_fps).limit_denominator(1001)
    p_frame_dur = Fraction(p_fps_frac.denominator, p_fps_frac.numerator)
    p_frame_dur_str = f"{p_frame_dur.numerator}/{p_frame_dur.denominator}s"
    seq_dur_sec = max((j.duration_seconds for j in jobs), default=primary.duration_seconds)
    seq_dur_str = _format_fcpxml_duration(seq_dur_sec)

    resources: list[str] = []
    format_ids: dict[tuple[int, int, str], str] = {}
    asset_entries: list[tuple[JobRecord, str, str, str]] = []

    next_res_num = 1
    for job in jobs:
        j_fps = job.fps if job.fps > 0 else primary_fps
        j_frac = Fraction(j_fps).limit_denominator(1001)
        j_fd = Fraction(j_frac.denominator, j_frac.numerator)
        j_fd_str = f"{j_fd.numerator}/{j_fd.denominator}s"
        fmt_key = (job.width, job.height, j_fd_str)
        fmt_id = format_ids.get(fmt_key)
        if fmt_id is None:
            fmt_id = f"r{next_res_num}"
            next_res_num += 1
            format_ids[fmt_key] = fmt_id
            resources.append(
                f'    <format id={quoteattr(fmt_id)} name="FFVideoFormatRateUndefined" '
                f'frameDuration={quoteattr(j_fd_str)} '
                f'width={quoteattr(str(job.width))} '
                f'height={quoteattr(str(job.height))}/>'
            )

        asset_id = f"r{next_res_num}"
        next_res_num += 1
        media_uri = Path(job.local_path).resolve().as_uri()
        clip_dur_str = _format_fcpxml_duration(job.duration_seconds)
        stem = Path(job.filename).stem
        resources.append(
            f'    <asset id={quoteattr(asset_id)} name={quoteattr(stem)} start="0s" '
            f'duration={quoteattr(clip_dur_str)} hasVideo="1" hasAudio="0" format={quoteattr(fmt_id)}>'
        )
        resources.append(f'      <media-rep kind="original-media" src={quoteattr(media_uri)}/>')
        resources.append("    </asset>")
        asset_entries.append((job, fmt_id, asset_id, clip_dur_str))

    primary_job, primary_fmt_id, primary_asset_id, primary_dur_str = asset_entries[0]
    primary_stem = Path(primary_job.filename).stem

    meta_parts: list[str] = []
    if event_meta:
        for k in ("city", "street", "reason", "timestamp"):
            val = event_meta.get(k)
            if val:
                meta_parts.append(f"{k}={val}")
    if primary_job.has_sei and primary_job.sei_summary:
        sei = primary_job.sei_summary
        if sei.get("max_speed_mph") is not None:
            meta_parts.append(f"max_mph={sei['max_speed_mph']}")
        if sei.get("gear_states"):
            meta_parts.append(f"gear={','.join(str(g) for g in sei['gear_states'])}")
    if note and note.strip():
        meta_parts.append(note.strip())

    marker_val = f"Event {event_id} ({len(jobs)} cams)"
    marker_note = "; ".join(meta_parts) if meta_parts else f"Created {primary_job.created_at}"

    connected_clips: list[str] = []
    for lane_idx, (sec_job, _fmt_id, sec_asset_id, sec_dur_str) in enumerate(
        asset_entries[1:], start=1
    ):
        sec_stem = Path(sec_job.filename).stem
        connected_clips.append(
            f'              <asset-clip ref={quoteattr(sec_asset_id)} lane={quoteattr(str(lane_idx))} '
            f'offset="0s" name={quoteattr(sec_stem)} duration={quoteattr(sec_dur_str)} '
            f'start="0s" tcFormat="NDF">'
        )
        connected_clips.append(
            f'                <keyword start="0s" duration={quoteattr(sec_dur_str)} '
            f'value={quoteattr(f"camera:{sec_job.camera}")}/>'
        )
        connected_clips.append("              </asset-clip>")

    lines = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        "<!DOCTYPE fcpxml>",
        '<fcpxml version="1.10">',
        "  <resources>",
        *resources,
        "  </resources>",
        "  <library>",
        f'    <event name={quoteattr(f"Tesla 6-Cam Studio - {vehicle}")}>',
        f'      <project name={quoteattr(event_id)}>',
        (
            f'        <sequence format={quoteattr(primary_fmt_id)} '
            f'duration={quoteattr(seq_dur_str)} tcStart="0s" tcFormat="NDF">'
        ),
        "          <spine>",
        (
            f'            <asset-clip ref={quoteattr(primary_asset_id)} offset="0s" '
            f'name={quoteattr(primary_stem)} duration={quoteattr(primary_dur_str)} '
            f'start="0s" tcFormat="NDF">'
        ),
        (
            f'              <marker start="0s" duration={quoteattr(p_frame_dur_str)} '
            f'value={quoteattr(marker_val)} note={quoteattr(marker_note)}/>'
        ),
        (
            f'              <keyword start="0s" duration={quoteattr(primary_dur_str)} '
            f'value={quoteattr(vehicle)}/>'
        ),
        (
            f'              <keyword start="0s" duration={quoteattr(primary_dur_str)} '
            f'value={quoteattr(f"event:{event_id}")}/>'
        ),
        (
            f'              <keyword start="0s" duration={quoteattr(primary_dur_str)} '
            f'value={quoteattr(f"camera:{primary_job.camera}")}/>'
        ),
        *connected_clips,
        "            </asset-clip>",
        "          </spine>",
        "        </sequence>",
        "      </project>",
        "    </event>",
        "  </library>",
        "</fcpxml>",
        "",
    ]
    return "\n".join(lines)


def write_fcpxml(fcpxml_path: Path, content: str) -> None:
    """Atomically write an FCPXML sidecar using temp file + fsync + os.replace."""
    target = Path(fcpxml_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(
        f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
        fsync_directory(target.parent)
    finally:
        tmp_path.unlink(missing_ok=True)


def write_sidecar(sidecar_path: Path, payload: dict[str, Any]) -> None:
    """Atomically write a JSON sidecar using temp file + fsync + os.replace."""
    target = Path(sidecar_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_name(
        f".{target.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    encoded = json.dumps(payload, indent=2) + "\n"
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, target)
        fsync_directory(target.parent)
    finally:
        tmp_path.unlink(missing_ok=True)


def update_sidecar_from_job(job: JobRecord, fcpxml_remote_uri: str | None = None) -> None:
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
            "camera": job.camera,
            "fcpxml_path": job.fcpxml_path,
            "event_id": job.event_id,
            "has_sei": job.has_sei,
            "sei_summary": job.sei_summary,
        }
    )
    if fcpxml_remote_uri is not None:
        merged["fcpxml_remote_uri"] = fcpxml_remote_uri
    elif "fcpxml_remote_uri" not in merged:
        merged["fcpxml_remote_uri"] = None
    write_sidecar(sidecar, merged)
