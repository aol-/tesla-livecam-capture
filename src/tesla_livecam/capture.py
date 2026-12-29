"""Pluggable capture adapters and validated recording pipeline."""

from __future__ import annotations

import os
import shutil
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Protocol

from tesla_livecam.config import VALID_ADAPTERS, AppConfig
from tesla_livecam.errors import AdapterUnavailableError, CaptureError, ConfigError
from tesla_livecam.media import (
    build_fcpxml,
    build_recording_paths,
    normalize_to_faststart,
    probe_media,
    resolve_binary,
    write_fcpxml,
    write_sidecar,
)
from tesla_livecam.models import (
    CaptureResult,
    JobStatus,
    format_iso_utc,
    normalize_camera_name,
    utc_now_iso,
)


class CaptureAdapter(Protocol):
    """Protocol implemented by all live-cam capture adapters."""

    name: str

    def capture(self, raw_output_path: Path, duration_seconds: int) -> tuple[str, bool]:
        """Capture raw video to raw_output_path and return (source_detail, requires_reencode)."""


class FixtureCaptureAdapter:
    """Deterministic capture adapter using a local sample video or ffmpeg testsrc2."""

    name = "fixture"

    def __init__(self, config: AppConfig) -> None:
        self.config = config

    def capture(self, raw_output_path: Path, duration_seconds: int) -> tuple[str, bool]:
        source_path = self.config.capture.fixture.source_path.strip()
        if source_path:
            src = Path(source_path)
            if not src.is_file():
                raise AdapterUnavailableError(f"Fixture source_path does not exist: {src}")
            shutil.copyfile(src, raw_output_path)
            return f"fixture:file:{src}", False

        ffmpeg = resolve_binary(
            self.config.capture.ffmpeg_bin,
            "Install ffmpeg (e.g., `pacman -S ffmpeg` or `apt install ffmpeg`).",
        )
        resolution = self.config.capture.resolution.strip()
        fps = self.config.capture.fps
        cmd = [
            ffmpeg,
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            f"testsrc2=size={resolution}:rate={fps}",
            "-t",
            str(duration_seconds),
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "-movflags",
            "+faststart",
            str(raw_output_path),
        ]
        timeout = duration_seconds + 30
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
        except subprocess.TimeoutExpired as exc:
            raise CaptureError(f"Fixture ffmpeg capture timed out after {timeout}s") from exc
        except OSError as exc:
            raise AdapterUnavailableError(f"Failed to run ffmpeg ({ffmpeg}): {exc}") from exc

        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
            raise CaptureError(f"Fixture ffmpeg capture failed: {detail}")
        if not raw_output_path.is_file() or raw_output_path.stat().st_size <= 0:
            raise CaptureError("Fixture ffmpeg capture produced no output data")
        return f"fixture:testsrc2:{resolution}@{fps}", False


class StreamCaptureAdapter:
    """Capture adapter reading RTSP/HTTP/HLS/V4L2/file streams via ffmpeg."""

    name = "stream"

    def __init__(self, config: AppConfig) -> None:
        self.config = config

    def capture(self, raw_output_path: Path, duration_seconds: int) -> tuple[str, bool]:
        stream_cfg = self.config.capture.stream
        url = stream_cfg.url.strip()
        if not url:
            raise AdapterUnavailableError(
                "capture.stream.url is empty; configure an RTSP/HTTP/V4L2 URL or set TESLA_LIVECAM_STREAM_URL"
            )
        ffmpeg = resolve_binary(
            self.config.capture.ffmpeg_bin,
            "Install ffmpeg to use the stream capture adapter.",
        )

        cmd: list[str] = [ffmpeg, "-y", "-v", "error"]
        if stream_cfg.input_format.strip():
            cmd.extend(["-f", stream_cfg.input_format.strip()])
        if stream_cfg.input_args:
            cmd.extend(stream_cfg.input_args)
        keep_audio = self.config.capture.keep_audio
        cmd.extend(["-i", url, "-t", str(duration_seconds), "-map", "0:v:0"])
        if keep_audio:
            cmd.extend(["-map", "0:a?"])

        if stream_cfg.reencode:
            cmd.extend(["-c:v", "libx264", "-pix_fmt", "yuv420p", "-preset", "veryfast"])
        else:
            cmd.extend(["-c:v", "copy"])
        if keep_audio:
            cmd.extend(["-c:a", "aac", "-b:a", "128k"])
        else:
            cmd.append("-an")
        cmd.append(str(raw_output_path))

        timeout = duration_seconds + 30
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
        except subprocess.TimeoutExpired as exc:
            raise CaptureError(f"Stream ffmpeg capture timed out after {timeout}s") from exc
        except OSError as exc:
            raise AdapterUnavailableError(f"Failed to run ffmpeg ({ffmpeg}): {exc}") from exc

        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
            raise CaptureError(f"Stream capture failed for {url}: {detail}")
        if not raw_output_path.is_file() or raw_output_path.stat().st_size <= 0:
            raise CaptureError(f"Stream capture produced empty output for {url}")
        return f"stream:{url}", False


def _parse_adb_devices(output: str) -> tuple[list[str], list[tuple[str, str]]]:
    ready: list[str] = []
    non_ready: list[tuple[str, str]] = []
    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("*") or line.lower().startswith("list of devices attached"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        serial, state = parts[0], parts[1]
        if state == "device":
            ready.append(serial)
        else:
            non_ready.append((serial, state))
    return ready, non_ready


class AdbCaptureAdapter:
    """Capture Tesla Live-Cam displayed on an Android device via ADB screenrecord."""

    name = "adb"

    def __init__(self, config: AppConfig) -> None:
        self.config = config

    def _select_device(self, adb: str) -> str:
        try:
            proc = subprocess.run(
                [adb, "devices"],
                capture_output=True,
                text=True,
                timeout=15,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise CaptureError("Timed out querying connected devices via `adb devices`") from exc
        except OSError as exc:
            raise AdapterUnavailableError(f"Failed to execute adb ({adb}): {exc}") from exc

        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
            raise AdapterUnavailableError(f"`adb devices` failed: {detail}")

        ready, non_ready = _parse_adb_devices(proc.stdout)
        configured = self.config.capture.adb.serial.strip()

        if configured:
            if configured in ready:
                return configured
            for serial, state in non_ready:
                if serial == configured:
                    raise AdapterUnavailableError(
                        f"ADB device {configured!r} is in state {state!r}; "
                        "unlock the phone and accept the USB debugging authorization prompt."
                    )
            raise AdapterUnavailableError(
                f"Configured ADB device {configured!r} is not connected (ready devices: {ready or 'none'})"
            )

        if not ready:
            if non_ready:
                summary = ", ".join(f"{s} ({st})" for s, st in non_ready)
                raise AdapterUnavailableError(
                    f"No authorized ADB devices ready (found: {summary}); "
                    "unlock the phone and accept USB debugging."
                )
            raise AdapterUnavailableError(
                "No ADB devices detected; connect your Android phone via USB or Wireless ADB and run `adb devices`."
            )
        if len(ready) > 1:
            raise AdapterUnavailableError(
                f"Multiple ready ADB devices detected ({', '.join(ready)}); "
                "set [capture.adb].serial in config.toml."
            )
        return ready[0]

    def capture(self, raw_output_path: Path, duration_seconds: int) -> tuple[str, bool]:
        if duration_seconds < 1 or duration_seconds > 180:
            raise ConfigError(
                f"ADB screenrecord supports 1..180 seconds per capture (got {duration_seconds}s). "
                "Use --duration <= 180."
            )

        adb_cfg = self.config.capture.adb
        adb = resolve_binary(
            adb_cfg.adb_bin,
            "Install Android Platform Tools (`adb`) and enable USB/Wireless Debugging on your phone.",
        )
        serial = self._select_device(adb)
        adb_prefix = [adb, "-s", serial]

        if adb_cfg.launch_tesla_app:
            launch_cmd = [
                *adb_prefix,
                "shell",
                "monkey",
                "-p",
                "com.teslamotors.tesla",
                "-c",
                "android.intent.category.LAUNCHER",
                "1",
            ]
            try:
                launch_proc = subprocess.run(
                    launch_cmd,
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raise CaptureError(f"Timed out launching Tesla app on ADB device {serial}") from exc
            except OSError as exc:
                raise AdapterUnavailableError(f"Failed to execute adb ({adb}): {exc}") from exc

            combined = f"{launch_proc.stdout}\n{launch_proc.stderr}".strip()
            combined_lower = combined.lower()
            if (
                launch_proc.returncode != 0
                or "no activities found" in combined_lower
                or "monkey aborted" in combined_lower
            ):
                detail = combined or f"exit {launch_proc.returncode}"
                raise CaptureError(
                    f"Failed to foreground Tesla app (com.teslamotors.tesla) on {serial}: {detail}"
                )

        record_opts = [
            "--bit-rate",
            str(adb_cfg.bit_rate),
            "--time-limit",
            str(duration_seconds),
        ]
        if adb_cfg.size.strip():
            record_opts.extend(["--size", adb_cfg.size.strip()])

        timeout = duration_seconds + 30
        if adb_cfg.method == "exec-out":
            cmd = [
                *adb_prefix,
                "exec-out",
                "screenrecord",
                "--output-format=h264",
                *record_opts,
                "-",
            ]
            try:
                with raw_output_path.open("wb") as fh:
                    proc = subprocess.run(
                        cmd,
                        stdout=fh,
                        stderr=subprocess.PIPE,
                        timeout=timeout,
                        check=False,
                    )
            except subprocess.TimeoutExpired as exc:
                raise CaptureError(f"ADB exec-out capture timed out after {timeout}s") from exc
            except OSError as exc:
                raise CaptureError(f"ADB exec-out capture failed due to OS error: {exc}") from exc

            if proc.returncode != 0:
                stderr_text = proc.stderr.decode("utf-8", errors="replace").strip()
                raise CaptureError(f"ADB exec-out screenrecord failed: {stderr_text or f'exit {proc.returncode}'}")
            if not raw_output_path.is_file() or raw_output_path.stat().st_size <= 0:
                raise CaptureError("ADB exec-out screenrecord produced no video bytes")
            return f"adb:exec-out:{serial}", False

        # pull mode
        base_remote = PurePosixPath(adb_cfg.remote_tmp_path or "/sdcard/tesla_livecam_tmp.mp4")
        suffix = base_remote.suffix or ".mp4"
        unique_remote = str(
            base_remote.with_name(f"{base_remote.stem}_{os.getpid()}_{uuid.uuid4().hex[:8]}{suffix}")
        )
        try:
            record_cmd = [*adb_prefix, "shell", "screenrecord", *record_opts, unique_remote]
            try:
                rec_proc = subprocess.run(
                    record_cmd,
                    capture_output=True,
                    text=True,
                    timeout=timeout,
                    check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raise CaptureError(f"ADB screenrecord timed out after {timeout}s") from exc
            except OSError as exc:
                raise CaptureError(f"ADB screenrecord failed: {exc}") from exc

            if rec_proc.returncode != 0:
                detail = rec_proc.stderr.strip() or rec_proc.stdout.strip() or f"exit {rec_proc.returncode}"
                raise CaptureError(f"ADB screenrecord failed on {serial}: {detail}")

            pull_cmd = [*adb_prefix, "pull", unique_remote, str(raw_output_path)]
            try:
                pull_proc = subprocess.run(
                    pull_cmd,
                    capture_output=True,
                    text=True,
                    timeout=60,
                    check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raise CaptureError("ADB pull timed out after 60s") from exc
            except OSError as exc:
                raise CaptureError(f"ADB pull failed: {exc}") from exc

            if pull_proc.returncode != 0:
                detail = pull_proc.stderr.strip() or pull_proc.stdout.strip() or f"exit {pull_proc.returncode}"
                raise CaptureError(f"ADB pull failed for {unique_remote}: {detail}")
            if not raw_output_path.is_file() or raw_output_path.stat().st_size <= 0:
                raise CaptureError("ADB pull produced an empty recording file")
            return f"adb:pull:{serial}", False
        finally:
            try:
                subprocess.run(
                    [*adb_prefix, "shell", "rm", "-f", unique_remote],
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
            except (OSError, subprocess.SubprocessError):
                pass


class CommandCaptureAdapter:
    """Capture adapter invoking a user-configured external command template."""

    name = "command"

    def __init__(self, config: AppConfig) -> None:
        self.config = config

    def capture(self, raw_output_path: Path, duration_seconds: int) -> tuple[str, bool]:
        argv_template = self.config.capture.command.argv
        if not argv_template:
            raise ConfigError("capture.command.argv must not be empty when adapter='command'")

        placeholders = {
            "output_path": str(raw_output_path),
            "duration": str(duration_seconds),
            "vehicle": self.config.general.vehicle,
            "timestamp": utc_now_iso(),
        }
        formatted_argv: list[str] = []
        for token in argv_template:
            try:
                formatted_argv.append(token.format(**placeholders))
            except (KeyError, ValueError, IndexError) as exc:
                raise ConfigError(
                    f"Invalid placeholder in capture.command.argv token {token!r}: {exc}"
                ) from exc

        timeout = self.config.capture.command.timeout_seconds
        try:
            proc = subprocess.run(
                formatted_argv,
                shell=False,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except FileNotFoundError as exc:
            raise AdapterUnavailableError(
                f"Capture command executable not found: {formatted_argv[0]!r}"
            ) from exc
        except subprocess.TimeoutExpired as exc:
            raise CaptureError(f"Capture command timed out after {timeout}s") from exc
        except OSError as exc:
            raise CaptureError(f"Capture command failed to launch: {exc}") from exc

        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
            raise CaptureError(f"Capture command failed: {detail}")
        if not raw_output_path.is_file() or raw_output_path.stat().st_size <= 0:
            raise CaptureError(f"Capture command did not produce a non-empty file at {raw_output_path}")

        return f"command:{formatted_argv[0]}", False


def get_capture_adapter(config: AppConfig, adapter_name: str | None = None) -> CaptureAdapter:
    """Instantiate the configured or overridden CaptureAdapter."""
    selected = (adapter_name or config.capture.adapter).strip()
    if selected not in VALID_ADAPTERS:
        raise ConfigError(f"Unknown capture adapter {selected!r}; expected one of {VALID_ADAPTERS}")
    if selected == "fixture":
        return FixtureCaptureAdapter(config)
    if selected == "stream":
        return StreamCaptureAdapter(config)
    if selected == "adb":
        return AdbCaptureAdapter(config)
    return CommandCaptureAdapter(config)


def capture_recording(
    config: AppConfig,
    adapter_override: str | None = None,
    duration_override: int | None = None,
    note: str | None = None,
    camera: str | None = None,
) -> CaptureResult:
    """Capture, normalize to faststart MP4, validate with ffprobe, and write sidecars."""
    camera_tag = normalize_camera_name(camera)
    duration = (
        duration_override if duration_override is not None else config.capture.duration_seconds
    )
    if isinstance(duration, bool) or not isinstance(duration, int) or duration <= 0:
        raise ConfigError(f"Capture duration must be a positive integer (got {duration!r})")

    adapter = get_capture_adapter(config, adapter_name=adapter_override)
    config.general.recordings_dir.mkdir(parents=True, exist_ok=True)

    created_dt = datetime.now(timezone.utc)
    created_at = format_iso_utc(created_dt)
    final_mp4, sidecar_json = build_recording_paths(
        config.general.recordings_dir,
        config.general.vehicle_slug,
        ts=created_dt,
    )
    fcpxml_path = final_mp4.with_suffix(".fcpxml") if config.storage.generate_fcpxml else None
    raw_part = final_mp4.with_name(f"{final_mp4.name}.raw.part.mp4")
    remux_part = final_mp4.with_name(f"{final_mp4.name}.remux.part.mp4")

    try:
        source_detail, requires_reencode = adapter.capture(raw_part, duration)
        norm_timeout = max(duration + 60, 120)
        comment_parts = [f"camera={camera_tag}", f"adapter={adapter.name}"]
        if note and note.strip():
            comment_parts.append(f"note={note.strip()}")
        mp4_metadata = {
            "title": f"{config.general.vehicle} Live-Cam ({camera_tag}) {created_at}",
            "artist": config.general.vehicle,
            "creation_time": created_at,
            "comment": "; ".join(comment_parts),
        }
        normalize_to_faststart(
            raw_part,
            final_mp4,
            ffmpeg_bin=config.capture.ffmpeg_bin,
            video_filter=config.capture.video_filter,
            reencode=requires_reencode,
            keep_audio=config.capture.keep_audio,
            metadata=mp4_metadata,
            timeout_seconds=norm_timeout,
        )
        media_info = probe_media(final_mp4, ffprobe_bin=config.capture.ffprobe_bin)

        if fcpxml_path is not None:
            fcpxml_content = build_fcpxml(
                final_mp4,
                media_info,
                vehicle=config.general.vehicle,
                created_at=created_at,
                camera=camera_tag,
                note=note,
            )
            write_fcpxml(fcpxml_path, fcpxml_content)

        sidecar_payload = {
            "vehicle": config.general.vehicle,
            "vehicle_slug": config.general.vehicle_slug,
            "adapter": adapter.name,
            "source_detail": source_detail,
            "created_at": created_at,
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
            "audio_codec": media_info.audio_codec,
            "audio_sample_rate": media_info.audio_sample_rate,
            "audio_channels": media_info.audio_channels,
            "fcpxml_path": str(fcpxml_path) if fcpxml_path is not None else None,
            "fcpxml_remote_uri": None,
            "note": note,
            "upload_status": JobStatus.CAPTURED.value,
            "upload_backend": config.storage.backend,
            "attempts": 0,
            "last_error": None,
            "remote_id": None,
            "remote_uri": None,
            "uploaded_at": None,
        }
        write_sidecar(sidecar_json, sidecar_payload)

        return CaptureResult(
            media_path=final_mp4,
            sidecar_path=sidecar_json,
            media_info=media_info,
            adapter=adapter.name,
            source_detail=source_detail,
            vehicle=config.general.vehicle,
            created_at=created_at,
            note=note,
            camera=camera_tag,
            fcpxml_path=fcpxml_path,
        )
    except Exception:
        remux_part.unlink(missing_ok=True)
        final_mp4.unlink(missing_ok=True)
        sidecar_json.unlink(missing_ok=True)
        if fcpxml_path is not None:
            fcpxml_path.unlink(missing_ok=True)
        raise
    finally:
        raw_part.unlink(missing_ok=True)
