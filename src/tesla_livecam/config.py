"""Configuration schema, TOML loading, environment overrides, and validation."""

from __future__ import annotations

import json
import os
import re
import tomllib
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from tesla_livecam.errors import ConfigError

VALID_ADAPTERS: tuple[str, ...] = ("adb", "stream", "command", "fixture")
VALID_STORAGE_BACKENDS: tuple[str, ...] = ("local_dir", "gdrive", "http", "command")
VALID_ADB_METHODS: tuple[str, ...] = ("exec-out", "pull")
VALID_HTTP_METHODS: tuple[str, ...] = ("PUT", "POST")

VEHICLE_SLUG_RE = re.compile(r"^[A-Za-z0-9_-]+$")
RESOLUTION_RE = re.compile(r"^(\d+)x(\d+)$")


def expand_path(raw: str | Path) -> Path:
    """Expand environment variables and ~ on a filesystem path."""
    return Path(os.path.expandvars(str(raw))).expanduser()


def _expand_str_path(raw: str) -> str:
    """Expand environment variables and ~ on a non-empty path or binary string."""
    if not raw:
        return ""
    return os.path.expanduser(os.path.expandvars(raw))


def default_config_path() -> Path:
    """Return the default configuration file path under XDG_CONFIG_HOME or ~/.config."""
    xdg_config = os.environ.get("XDG_CONFIG_HOME", "").strip()
    base = expand_path(xdg_config) if xdg_config else Path.home() / ".config"
    return base / "tesla-livecam" / "config.toml"


@dataclass(slots=True)
class GeneralConfig:
    """General application settings."""

    vehicle: str = "2026 Model Y"
    vehicle_slug: str = "model-y"
    recordings_dir: Path = field(default_factory=lambda: expand_path("~/Videos/tesla-livecam"))
    inbox_dir: Path = field(default_factory=lambda: expand_path("~/Videos/tesla-livecam-inbox"))
    state_dir: Path = field(default_factory=lambda: expand_path("~/.local/share/tesla-livecam"))
    notify: bool = True
    webhook_url: str = ""
    delete_local_after_upload: bool = False
    delete_inbox_after_ingest: bool = True
    log_level: str = "INFO"


@dataclass(slots=True)
class AdbCaptureConfig:
    """Android ADB screenrecord capture adapter configuration."""

    adb_bin: str = "adb"
    serial: str = ""
    method: str = "pull"
    launch_tesla_app: bool = False
    bit_rate: int = 8_000_000
    size: str = ""
    remote_tmp_path: str = "/sdcard/tesla_livecam_tmp.mp4"


@dataclass(slots=True)
class StreamCaptureConfig:
    """FFmpeg stream capture adapter configuration."""

    url: str = ""
    input_format: str = ""
    input_args: list[str] = field(default_factory=list)
    reencode: bool = False


@dataclass(slots=True)
class CommandCaptureConfig:
    """Custom external capture command configuration."""

    argv: list[str] = field(default_factory=list)
    timeout_seconds: int = 120


@dataclass(slots=True)
class FixtureCaptureConfig:
    """Deterministic fixture capture adapter configuration."""

    source_path: str = ""


@dataclass(slots=True)
class CaptureConfig:
    """Capture pipeline configuration."""

    adapter: str = "fixture"
    duration_seconds: int = 15
    ffmpeg_bin: str = "ffmpeg"
    ffprobe_bin: str = "ffprobe"
    resolution: str = "1280x720"
    fps: int = 30
    video_filter: str = ""
    keep_audio: bool = True
    adb: AdbCaptureConfig = field(default_factory=AdbCaptureConfig)
    stream: StreamCaptureConfig = field(default_factory=StreamCaptureConfig)
    command: CommandCaptureConfig = field(default_factory=CommandCaptureConfig)
    fixture: FixtureCaptureConfig = field(default_factory=FixtureCaptureConfig)


@dataclass(slots=True)
class LocalDirStorageConfig:
    """Local directory storage backend configuration."""

    dest_dir: Path = field(default_factory=lambda: expand_path("~/Videos/tesla-livecam-edit"))


@dataclass(slots=True)
class GDriveStorageConfig:
    """Google Drive CLI storage backend configuration."""

    gdrive_bin: str = "gdrive"
    folder_id: str = ""
    timeout_seconds: int = 300


@dataclass(slots=True)
class HttpStorageConfig:
    """HTTP PUT/POST storage backend configuration."""

    url: str = ""
    method: str = "PUT"
    headers: dict[str, str] = field(default_factory=dict)
    bearer_token: str = ""
    timeout_seconds: int = 120
    expected_statuses: list[int] = field(default_factory=lambda: [200, 201, 204])


@dataclass(slots=True)
class CommandStorageConfig:
    """Custom external upload command configuration."""

    argv: list[str] = field(default_factory=list)
    timeout_seconds: int = 300


@dataclass(slots=True)
class StorageConfig:
    """Upload and retry storage configuration."""

    backend: str = "local_dir"
    upload_sidecar: bool = True
    generate_fcpxml: bool = True
    max_attempts: int = 10
    retry_base_seconds: int = 30
    retry_max_seconds: int = 3600
    local_dir: LocalDirStorageConfig = field(default_factory=LocalDirStorageConfig)
    gdrive: GDriveStorageConfig = field(default_factory=GDriveStorageConfig)
    http: HttpStorageConfig = field(default_factory=HttpStorageConfig)
    command: CommandStorageConfig = field(default_factory=CommandStorageConfig)


@dataclass(slots=True)
class ServerConfig:
    """Local HTTP trigger server configuration."""

    host: str = "127.0.0.1"
    port: int = 8787
    auth_token: str = ""
    retry_interval_seconds: int = 60


@dataclass(slots=True)
class Clip30Config:
    """Zero-dependency USB last-~30s multi-camera extractor & phone push settings."""

    usb_root: str = ""
    out_dir: Path = field(default_factory=lambda: expand_path("~/Videos/tesla-clip30-outbox"))
    clip_seconds: int = 30
    post_pad_seconds: int = 5
    poll_interval_seconds: int = 2
    settle_ms: int = 250
    push_url: str = ""
    push_token: str = ""
    gateway_port: int = 0
    gateway_iface: str = ""
    push_command_argv: list[str] = field(default_factory=list)
    push_timeout_seconds: int = 120


@dataclass(slots=True)
class AppConfig:
    """Top-level application configuration."""

    general: GeneralConfig = field(default_factory=GeneralConfig)
    capture: CaptureConfig = field(default_factory=CaptureConfig)
    storage: StorageConfig = field(default_factory=StorageConfig)
    server: ServerConfig = field(default_factory=ServerConfig)
    clip30: Clip30Config = field(default_factory=Clip30Config)
    config_file_path: Path | None = None
    config_file_exists: bool = False


def _expect_table(data: dict[str, Any], key: str, parent_name: str = "") -> dict[str, Any]:
    if key not in data:
        return {}
    value = data[key]
    if not isinstance(value, dict):
        qualified = f"{parent_name}.{key}" if parent_name else key
        raise ConfigError(f"Configuration section [{qualified}] must be a TOML table")
    return value


def _expect_str(table: dict[str, Any], key: str, default: str, section: str) -> str:
    if key not in table:
        return default
    value = table[key]
    if not isinstance(value, str):
        raise ConfigError(f"Configuration key {section}.{key} must be a string")
    return value


def _expect_bool(table: dict[str, Any], key: str, default: bool, section: str) -> bool:
    if key not in table:
        return default
    value = table[key]
    if not isinstance(value, bool):
        raise ConfigError(f"Configuration key {section}.{key} must be a boolean")
    return value


def _expect_int(table: dict[str, Any], key: str, default: int, section: str) -> int:
    if key not in table:
        return default
    value = table[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"Configuration key {section}.{key} must be an integer")
    return value


def _expect_str_list(table: dict[str, Any], key: str, default: list[str], section: str) -> list[str]:
    if key not in table:
        return list(default)
    value = table[key]
    if not isinstance(value, list) or not all(isinstance(item, str) for item in value):
        raise ConfigError(f"Configuration key {section}.{key} must be a list of strings")
    return list(value)


def _expect_int_list(table: dict[str, Any], key: str, default: list[int], section: str) -> list[int]:
    if key not in table:
        return list(default)
    value = table[key]
    if not isinstance(value, list) or not all(
        not isinstance(item, bool) and isinstance(item, int) for item in value
    ):
        raise ConfigError(f"Configuration key {section}.{key} must be a list of integers")
    return list(value)


def _expect_str_dict(table: dict[str, Any], key: str, default: dict[str, str], section: str) -> dict[str, str]:
    if key not in table:
        return dict(default)
    value = table[key]
    if not isinstance(value, dict) or not all(
        isinstance(k, str) and isinstance(v, str) for k, v in value.items()
    ):
        raise ConfigError(f"Configuration key {section}.{key} must be a table of string values")
    return dict(value)


def _parse_int_env(var_name: str, raw: str) -> int:
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise ConfigError(f"Environment variable {var_name} must be an integer (got {raw!r})") from exc


def validate_config(config: AppConfig) -> None:
    """Validate all configuration invariants, raising ConfigError on invalid values."""
    if not config.general.vehicle.strip():
        raise ConfigError("general.vehicle must not be empty")
    if not VEHICLE_SLUG_RE.fullmatch(config.general.vehicle_slug):
        raise ConfigError(
            "general.vehicle_slug must match ^[A-Za-z0-9_-]+$ "
            f"(got {config.general.vehicle_slug!r})"
        )
    if not str(config.general.recordings_dir).strip():
        raise ConfigError("general.recordings_dir must not be empty")
    if not str(config.general.inbox_dir).strip():
        raise ConfigError("general.inbox_dir must not be empty")
    if not str(config.general.state_dir).strip():
        raise ConfigError("general.state_dir must not be empty")
    webhook_url = config.general.webhook_url.strip()
    if webhook_url:
        parsed_webhook = urllib.parse.urlsplit(webhook_url)
        if parsed_webhook.scheme.lower() not in ("http", "https") or not parsed_webhook.netloc:
            raise ConfigError(
                f"general.webhook_url must be a valid http:// or https:// URL (got {config.general.webhook_url!r})"
            )

    if config.capture.adapter not in VALID_ADAPTERS:
        raise ConfigError(
            f"capture.adapter must be one of {VALID_ADAPTERS} (got {config.capture.adapter!r})"
        )
    if isinstance(config.capture.duration_seconds, bool) or config.capture.duration_seconds <= 0:
        raise ConfigError("capture.duration_seconds must be > 0")
    if isinstance(config.capture.fps, bool) or config.capture.fps <= 0:
        raise ConfigError("capture.fps must be > 0")
    res_match = RESOLUTION_RE.fullmatch(config.capture.resolution.strip())
    if not res_match or int(res_match.group(1)) <= 0 or int(res_match.group(2)) <= 0:
        raise ConfigError(
            f"capture.resolution must match '<width>x<height>' with positive dimensions (got {config.capture.resolution!r})"
        )

    if config.capture.adb.method not in VALID_ADB_METHODS:
        raise ConfigError(
            f"capture.adb.method must be one of {VALID_ADB_METHODS} (got {config.capture.adb.method!r})"
        )
    if isinstance(config.capture.adb.bit_rate, bool) or config.capture.adb.bit_rate <= 0:
        raise ConfigError("capture.adb.bit_rate must be > 0")
    if config.capture.adb.size.strip():
        size_match = RESOLUTION_RE.fullmatch(config.capture.adb.size.strip())
        if not size_match or int(size_match.group(1)) <= 0 or int(size_match.group(2)) <= 0:
            raise ConfigError(
                f"capture.adb.size must be empty or '<width>x<height>' with positive dimensions (got {config.capture.adb.size!r})"
            )

    if isinstance(config.capture.command.timeout_seconds, bool) or config.capture.command.timeout_seconds <= 0:
        raise ConfigError("capture.command.timeout_seconds must be > 0")

    if config.storage.backend not in VALID_STORAGE_BACKENDS:
        raise ConfigError(
            f"storage.backend must be one of {VALID_STORAGE_BACKENDS} (got {config.storage.backend!r})"
        )
    if isinstance(config.storage.max_attempts, bool) or config.storage.max_attempts < 1:
        raise ConfigError("storage.max_attempts must be >= 1")
    if isinstance(config.storage.retry_base_seconds, bool) or config.storage.retry_base_seconds < 1:
        raise ConfigError("storage.retry_base_seconds must be >= 1")
    if (
        isinstance(config.storage.retry_max_seconds, bool)
        or config.storage.retry_max_seconds < config.storage.retry_base_seconds
    ):
        raise ConfigError("storage.retry_max_seconds must be >= storage.retry_base_seconds")

    if isinstance(config.storage.gdrive.timeout_seconds, bool) or config.storage.gdrive.timeout_seconds <= 0:
        raise ConfigError("storage.gdrive.timeout_seconds must be > 0")
    if config.storage.http.method not in VALID_HTTP_METHODS:
        raise ConfigError(
            f"storage.http.method must be one of {VALID_HTTP_METHODS} (got {config.storage.http.method!r})"
        )
    if isinstance(config.storage.http.timeout_seconds, bool) or config.storage.http.timeout_seconds <= 0:
        raise ConfigError("storage.http.timeout_seconds must be > 0")
    if not config.storage.http.expected_statuses:
        raise ConfigError("storage.http.expected_statuses must not be empty")
    for status_code in config.storage.http.expected_statuses:
        if isinstance(status_code, bool) or not (100 <= status_code <= 599):
            raise ConfigError(
                f"storage.http.expected_statuses entries must be valid HTTP status codes (got {status_code!r})"
            )
    if isinstance(config.storage.command.timeout_seconds, bool) or config.storage.command.timeout_seconds <= 0:
        raise ConfigError("storage.command.timeout_seconds must be > 0")

    if not config.server.host.strip():
        raise ConfigError("server.host must not be empty")
    if isinstance(config.server.port, bool) or not (1 <= config.server.port <= 65535):
        raise ConfigError(f"server.port must be between 1 and 65535 (got {config.server.port!r})")
    if isinstance(config.server.retry_interval_seconds, bool) or config.server.retry_interval_seconds < 0:
        raise ConfigError("server.retry_interval_seconds must be >= 0")

    if isinstance(config.clip30.clip_seconds, bool) or config.clip30.clip_seconds <= 0:
        raise ConfigError("clip30.clip_seconds must be > 0")
    if isinstance(config.clip30.post_pad_seconds, bool) or config.clip30.post_pad_seconds < 0:
        raise ConfigError("clip30.post_pad_seconds must be >= 0")
    if isinstance(config.clip30.poll_interval_seconds, bool) or config.clip30.poll_interval_seconds < 1:
        raise ConfigError("clip30.poll_interval_seconds must be >= 1")
    if isinstance(config.clip30.settle_ms, bool) or config.clip30.settle_ms < 0:
        raise ConfigError("clip30.settle_ms must be >= 0")
    if isinstance(config.clip30.gateway_port, bool) or not (0 <= config.clip30.gateway_port <= 65535):
        raise ConfigError("clip30.gateway_port must be between 0 and 65535")
    if isinstance(config.clip30.push_timeout_seconds, bool) or config.clip30.push_timeout_seconds <= 0:
        raise ConfigError("clip30.push_timeout_seconds must be > 0")
    push_url = config.clip30.push_url.strip()
    if push_url:
        probe_url = push_url.replace("{gateway_ip}", "192.168.43.1")
        parsed_push = urllib.parse.urlsplit(probe_url)
        if parsed_push.scheme.lower() not in ("http", "https") or not parsed_push.netloc:
            raise ConfigError(
                f"clip30.push_url must be a valid http:// or https:// URL template (got {config.clip30.push_url!r})"
            )


def load_config(config_path: str | Path | None = None) -> AppConfig:
    """Load configuration from TOML file (if present), apply env overrides, and validate."""
    selected_path: Path | None = None
    config_exists = False

    if config_path is not None:
        candidate = expand_path(config_path)
        if not candidate.is_file():
            raise ConfigError(f"Explicit configuration file does not exist: {candidate}")
        selected_path = candidate
        config_exists = True
    else:
        env_config = os.environ.get("TESLA_LIVECAM_CONFIG", "").strip()
        if env_config:
            candidate = expand_path(env_config)
            if not candidate.is_file():
                raise ConfigError(f"TESLA_LIVECAM_CONFIG file does not exist: {candidate}")
            selected_path = candidate
            config_exists = True
        else:
            candidate = default_config_path()
            selected_path = candidate
            config_exists = candidate.is_file()

    raw_data: dict[str, Any] = {}
    if config_exists and selected_path is not None:
        try:
            with selected_path.open("rb") as fh:
                parsed = tomllib.load(fh)
        except (tomllib.TOMLDecodeError, OSError) as exc:
            raise ConfigError(f"Failed to read configuration file {selected_path}: {exc}") from exc
        if not isinstance(parsed, dict):
            raise ConfigError(f"Configuration file {selected_path} must contain a TOML table")
        raw_data = parsed

    general_tbl = _expect_table(raw_data, "general")
    capture_tbl = _expect_table(raw_data, "capture")
    capture_adb_tbl = _expect_table(capture_tbl, "adb", "capture")
    capture_stream_tbl = _expect_table(capture_tbl, "stream", "capture")
    capture_command_tbl = _expect_table(capture_tbl, "command", "capture")
    capture_fixture_tbl = _expect_table(capture_tbl, "fixture", "capture")

    storage_tbl = _expect_table(raw_data, "storage")
    storage_local_tbl = _expect_table(storage_tbl, "local_dir", "storage")
    storage_gdrive_tbl = _expect_table(storage_tbl, "gdrive", "storage")
    storage_http_tbl = _expect_table(storage_tbl, "http", "storage")
    storage_command_tbl = _expect_table(storage_tbl, "command", "storage")

    server_tbl = _expect_table(raw_data, "server")
    clip30_tbl = _expect_table(raw_data, "clip30")

    general = GeneralConfig(
        vehicle=_expect_str(general_tbl, "vehicle", "2026 Model Y", "general"),
        vehicle_slug=_expect_str(general_tbl, "vehicle_slug", "model-y", "general"),
        recordings_dir=expand_path(
            _expect_str(general_tbl, "recordings_dir", "~/Videos/tesla-livecam", "general")
        ),
        inbox_dir=expand_path(
            _expect_str(general_tbl, "inbox_dir", "~/Videos/tesla-livecam-inbox", "general")
        ),
        state_dir=expand_path(
            _expect_str(general_tbl, "state_dir", "~/.local/share/tesla-livecam", "general")
        ),
        notify=_expect_bool(general_tbl, "notify", True, "general"),
        webhook_url=_expect_str(general_tbl, "webhook_url", "", "general"),
        delete_local_after_upload=_expect_bool(
            general_tbl, "delete_local_after_upload", False, "general"
        ),
        delete_inbox_after_ingest=_expect_bool(
            general_tbl, "delete_inbox_after_ingest", True, "general"
        ),
        log_level=_expect_str(general_tbl, "log_level", "INFO", "general"),
    )

    capture = CaptureConfig(
        adapter=_expect_str(capture_tbl, "adapter", "fixture", "capture"),
        duration_seconds=_expect_int(capture_tbl, "duration_seconds", 15, "capture"),
        ffmpeg_bin=_expand_str_path(_expect_str(capture_tbl, "ffmpeg_bin", "ffmpeg", "capture")),
        ffprobe_bin=_expand_str_path(_expect_str(capture_tbl, "ffprobe_bin", "ffprobe", "capture")),
        resolution=_expect_str(capture_tbl, "resolution", "1280x720", "capture"),
        fps=_expect_int(capture_tbl, "fps", 30, "capture"),
        video_filter=_expect_str(capture_tbl, "video_filter", "", "capture"),
        keep_audio=_expect_bool(capture_tbl, "keep_audio", True, "capture"),
        adb=AdbCaptureConfig(
            adb_bin=_expand_str_path(_expect_str(capture_adb_tbl, "adb_bin", "adb", "capture.adb")),
            serial=_expect_str(capture_adb_tbl, "serial", "", "capture.adb"),
            method=_expect_str(capture_adb_tbl, "method", "pull", "capture.adb"),
            launch_tesla_app=_expect_bool(
                capture_adb_tbl, "launch_tesla_app", False, "capture.adb"
            ),
            bit_rate=_expect_int(capture_adb_tbl, "bit_rate", 8_000_000, "capture.adb"),
            size=_expect_str(capture_adb_tbl, "size", "", "capture.adb"),
            remote_tmp_path=_expect_str(
                capture_adb_tbl, "remote_tmp_path", "/sdcard/tesla_livecam_tmp.mp4", "capture.adb"
            ),
        ),
        stream=StreamCaptureConfig(
            url=_expect_str(capture_stream_tbl, "url", "", "capture.stream"),
            input_format=_expect_str(capture_stream_tbl, "input_format", "", "capture.stream"),
            input_args=_expect_str_list(capture_stream_tbl, "input_args", [], "capture.stream"),
            reencode=_expect_bool(capture_stream_tbl, "reencode", False, "capture.stream"),
        ),
        command=CommandCaptureConfig(
            argv=_expect_str_list(capture_command_tbl, "argv", [], "capture.command"),
            timeout_seconds=_expect_int(
                capture_command_tbl, "timeout_seconds", 120, "capture.command"
            ),
        ),
        fixture=FixtureCaptureConfig(
            source_path=_expand_str_path(
                _expect_str(capture_fixture_tbl, "source_path", "", "capture.fixture")
            ),
        ),
    )

    storage = StorageConfig(
        backend=_expect_str(storage_tbl, "backend", "local_dir", "storage"),
        upload_sidecar=_expect_bool(storage_tbl, "upload_sidecar", True, "storage"),
        generate_fcpxml=_expect_bool(storage_tbl, "generate_fcpxml", True, "storage"),
        max_attempts=_expect_int(storage_tbl, "max_attempts", 10, "storage"),
        retry_base_seconds=_expect_int(storage_tbl, "retry_base_seconds", 30, "storage"),
        retry_max_seconds=_expect_int(storage_tbl, "retry_max_seconds", 3600, "storage"),
        local_dir=LocalDirStorageConfig(
            dest_dir=expand_path(
                _expect_str(
                    storage_local_tbl,
                    "dest_dir",
                    "~/Videos/tesla-livecam-edit",
                    "storage.local_dir",
                )
            ),
        ),
        gdrive=GDriveStorageConfig(
            gdrive_bin=_expand_str_path(
                _expect_str(storage_gdrive_tbl, "gdrive_bin", "gdrive", "storage.gdrive")
            ),
            folder_id=_expect_str(storage_gdrive_tbl, "folder_id", "", "storage.gdrive"),
            timeout_seconds=_expect_int(
                storage_gdrive_tbl, "timeout_seconds", 300, "storage.gdrive"
            ),
        ),
        http=HttpStorageConfig(
            url=_expect_str(storage_http_tbl, "url", "", "storage.http"),
            method=_expect_str(storage_http_tbl, "method", "PUT", "storage.http"),
            headers=_expect_str_dict(storage_http_tbl, "headers", {}, "storage.http"),
            bearer_token=_expect_str(storage_http_tbl, "bearer_token", "", "storage.http"),
            timeout_seconds=_expect_int(storage_http_tbl, "timeout_seconds", 120, "storage.http"),
            expected_statuses=_expect_int_list(
                storage_http_tbl, "expected_statuses", [200, 201, 204], "storage.http"
            ),
        ),
        command=CommandStorageConfig(
            argv=_expect_str_list(storage_command_tbl, "argv", [], "storage.command"),
            timeout_seconds=_expect_int(
                storage_command_tbl, "timeout_seconds", 300, "storage.command"
            ),
        ),
    )

    server = ServerConfig(
        host=_expect_str(server_tbl, "host", "127.0.0.1", "server"),
        port=_expect_int(server_tbl, "port", 8787, "server"),
        auth_token=_expect_str(server_tbl, "auth_token", "", "server"),
        retry_interval_seconds=_expect_int(server_tbl, "retry_interval_seconds", 60, "server"),
    )

    clip30 = Clip30Config(
        usb_root=_expand_str_path(_expect_str(clip30_tbl, "usb_root", "", "clip30")),
        out_dir=expand_path(
            _expect_str(clip30_tbl, "out_dir", "~/Videos/tesla-clip30-outbox", "clip30")
        ),
        clip_seconds=_expect_int(clip30_tbl, "clip_seconds", 30, "clip30"),
        post_pad_seconds=_expect_int(clip30_tbl, "post_pad_seconds", 5, "clip30"),
        poll_interval_seconds=_expect_int(clip30_tbl, "poll_interval_seconds", 2, "clip30"),
        settle_ms=_expect_int(clip30_tbl, "settle_ms", 250, "clip30"),
        push_url=_expect_str(clip30_tbl, "push_url", "", "clip30"),
        push_token=_expect_str(clip30_tbl, "push_token", "", "clip30"),
        gateway_port=_expect_int(clip30_tbl, "gateway_port", 0, "clip30"),
        gateway_iface=_expect_str(clip30_tbl, "gateway_iface", "", "clip30"),
        push_command_argv=_expect_str_list(clip30_tbl, "push_command_argv", [], "clip30"),
        push_timeout_seconds=_expect_int(clip30_tbl, "push_timeout_seconds", 120, "clip30"),
    )

    # Apply environment variable overrides after TOML loading.
    if val := os.environ.get("TESLA_LIVECAM_RECORDINGS_DIR", "").strip():
        general.recordings_dir = expand_path(val)
    if val := os.environ.get("TESLA_LIVECAM_INBOX_DIR", "").strip():
        general.inbox_dir = expand_path(val)
    if val := os.environ.get("TESLA_LIVECAM_STATE_DIR", "").strip():
        general.state_dir = expand_path(val)
    if val := os.environ.get("TESLA_LIVECAM_WEBHOOK_URL", "").strip():
        general.webhook_url = val
    if val := os.environ.get("TESLA_LIVECAM_CAPTURE_ADAPTER", "").strip():
        capture.adapter = val
    if val := os.environ.get("TESLA_LIVECAM_CAPTURE_DURATION", "").strip():
        capture.duration_seconds = _parse_int_env("TESLA_LIVECAM_CAPTURE_DURATION", val)
    if val := os.environ.get("TESLA_LIVECAM_STREAM_URL", "").strip():
        capture.stream.url = val
    if val := os.environ.get("TESLA_LIVECAM_STORAGE_BACKEND", "").strip():
        storage.backend = val
    if val := os.environ.get("TESLA_LIVECAM_LOCAL_DEST_DIR", "").strip():
        storage.local_dir.dest_dir = expand_path(val)
    if val := os.environ.get("TESLA_LIVECAM_GDRIVE_FOLDER_ID", "").strip():
        storage.gdrive.folder_id = val
    if val := os.environ.get("TESLA_LIVECAM_HTTP_UPLOAD_URL", "").strip():
        storage.http.url = val
    if val := os.environ.get("TESLA_LIVECAM_HTTP_TOKEN", "").strip():
        storage.http.bearer_token = val
    if val := os.environ.get("TESLA_LIVECAM_SERVER_HOST", "").strip():
        server.host = val
    if val := os.environ.get("TESLA_LIVECAM_SERVER_PORT", "").strip():
        server.port = _parse_int_env("TESLA_LIVECAM_SERVER_PORT", val)
    if val := os.environ.get("TESLA_LIVECAM_SERVER_TOKEN", "").strip():
        server.auth_token = val
    if val := os.environ.get("TESLA_LIVECAM_CLIP30_USB_ROOT", "").strip():
        clip30.usb_root = _expand_str_path(val)
    if val := os.environ.get("TESLA_LIVECAM_CLIP30_OUT_DIR", "").strip():
        clip30.out_dir = expand_path(val)
    if val := os.environ.get("TESLA_LIVECAM_CLIP30_PUSH_URL", "").strip():
        clip30.push_url = val
    if val := os.environ.get("TESLA_LIVECAM_CLIP30_PUSH_TOKEN", "").strip():
        clip30.push_token = val

    config = AppConfig(
        general=general,
        capture=capture,
        storage=storage,
        server=server,
        clip30=clip30,
        config_file_path=selected_path,
        config_file_exists=config_exists,
    )
    validate_config(config)
    return config


def _toml_str(value: str) -> str:
    return json.dumps(value)


def _toml_bool(value: bool) -> str:
    return "true" if value else "false"


def _toml_str_list(values: list[str]) -> str:
    return "[" + ", ".join(_toml_str(v) for v in values) + "]"


def _toml_int_list(values: list[int]) -> str:
    return "[" + ", ".join(str(v) for v in values) + "]"


def _toml_inline_str_table(values: dict[str, str]) -> str:
    if not values:
        return "{}"
    pairs = ", ".join(f"{_toml_str(k)} = {_toml_str(v)}" for k, v in values.items())
    return "{ " + pairs + " }"


def render_default_config(config: AppConfig | None = None) -> str:
    """Render a valid TOML configuration string with defaults or from an AppConfig."""
    if config is None:
        return """[general]
vehicle = "2026 Model Y"
vehicle_slug = "model-y"
recordings_dir = "~/Videos/tesla-livecam"
inbox_dir = "~/Videos/tesla-livecam-inbox"
state_dir = "~/.local/share/tesla-livecam"
notify = true
webhook_url = ""                    # optional Discord/Slack webhook URL for setup reminders & alerts
delete_local_after_upload = false
delete_inbox_after_ingest = true
log_level = "INFO"

[capture]
adapter = "fixture"                 # "adb" | "stream" | "command" | "fixture"
duration_seconds = 15
ffmpeg_bin = "ffmpeg"
ffprobe_bin = "ffprobe"
resolution = "1280x720"
fps = 30
video_filter = ""                   # optional ffmpeg -vf filter (e.g. "crop=...,transpose=1")
keep_audio = true                   # preserve/transcode audio to AAC when present (true | false)

[capture.adb]
adb_bin = "adb"
serial = ""                         # optional ADB serial or host:port
method = "pull"                     # "pull" (VFR-accurate) | "exec-out"
launch_tesla_app = false            # true to auto-foreground com.teslamotors.tesla before recording
bit_rate = 8000000
size = ""                           # optional e.g. "1280x720"
remote_tmp_path = "/sdcard/tesla_livecam_tmp.mp4"

[capture.stream]
url = ""                            # e.g. rtsp://127.0.0.1:8554/tesla-livecam or /dev/video0
input_format = ""                   # optional ffmpeg -f (e.g. "v4l2", "rtsp")
input_args = []                     # optional list of extra ffmpeg input args
reencode = false                    # true to transcode to H.264/MP4, false to stream-copy when MP4/H264

[capture.command]
argv = []                           # e.g. ["my-capture", "{output_path}", "{duration}"]
timeout_seconds = 120

[capture.fixture]
source_path = ""                    # optional local .mp4 fixture; empty => ffmpeg testsrc2

[storage]
backend = "local_dir"               # "local_dir" | "gdrive" | "http" | "command"
upload_sidecar = true
generate_fcpxml = true              # write & upload FCPXML v1.10 NLE clip/marker sidecar
max_attempts = 10
retry_base_seconds = 30
retry_max_seconds = 3600

[storage.local_dir]
dest_dir = "~/Videos/tesla-livecam-edit"

[storage.gdrive]
gdrive_bin = "gdrive"
folder_id = ""
timeout_seconds = 300

[storage.http]
url = ""                            # e.g. "http://127.0.0.1:9000/uploads/{filename}"
method = "PUT"                      # "PUT" | "POST"
headers = {}                        # extra HTTP headers
bearer_token = ""                   # optional token; or set TESLA_LIVECAM_HTTP_TOKEN
timeout_seconds = 120
expected_statuses = [200, 201, 204]

[storage.command]
argv = []                           # e.g. ["rclone", "copyto", "{file_path}", "gdrive:Tesla/{filename}"]
timeout_seconds = 300

[server]
host = "127.0.0.1"
port = 8787
auth_token = ""                     # optional bearer/header token for POST /trigger, PUT /ingest, etc.
retry_interval_seconds = 60

[clip30]
usb_root = ""                       # TeslaCam USB mount / glovebox snapshot path
out_dir = "~/Videos/tesla-clip30-outbox"
clip_seconds = 30
post_pad_seconds = 5
poll_interval_seconds = 2
settle_ms = 250
push_url = ""                       # optional e.g. "http://{gateway_ip}:8787/ingest/{event_id}/{filename}"
push_token = ""
gateway_port = 0                    # optional hotspot gateway HTTP port when push_url is empty
gateway_iface = ""                  # optional Wi-Fi interface (e.g. "wlan0") for /proc/net/route lookup
push_command_argv = []              # optional command argv pushed per extracted event or file
push_timeout_seconds = 120
"""

    g = config.general
    c = config.capture
    s = config.storage
    srv = config.server
    c30 = config.clip30

    return "\n".join(
        [
            "[general]",
            f"vehicle = {_toml_str(g.vehicle)}",
            f"vehicle_slug = {_toml_str(g.vehicle_slug)}",
            f"recordings_dir = {_toml_str(str(g.recordings_dir))}",
            f"inbox_dir = {_toml_str(str(g.inbox_dir))}",
            f"state_dir = {_toml_str(str(g.state_dir))}",
            f"notify = {_toml_bool(g.notify)}",
            f"webhook_url = {_toml_str(g.webhook_url)}",
            f"delete_local_after_upload = {_toml_bool(g.delete_local_after_upload)}",
            f"delete_inbox_after_ingest = {_toml_bool(g.delete_inbox_after_ingest)}",
            f"log_level = {_toml_str(g.log_level)}",
            "",
            "[capture]",
            f"adapter = {_toml_str(c.adapter)}",
            f"duration_seconds = {c.duration_seconds}",
            f"ffmpeg_bin = {_toml_str(c.ffmpeg_bin)}",
            f"ffprobe_bin = {_toml_str(c.ffprobe_bin)}",
            f"resolution = {_toml_str(c.resolution)}",
            f"fps = {c.fps}",
            f"video_filter = {_toml_str(c.video_filter)}",
            f"keep_audio = {_toml_bool(c.keep_audio)}",
            "",
            "[capture.adb]",
            f"adb_bin = {_toml_str(c.adb.adb_bin)}",
            f"serial = {_toml_str(c.adb.serial)}",
            f"method = {_toml_str(c.adb.method)}",
            f"launch_tesla_app = {_toml_bool(c.adb.launch_tesla_app)}",
            f"bit_rate = {c.adb.bit_rate}",
            f"size = {_toml_str(c.adb.size)}",
            f"remote_tmp_path = {_toml_str(c.adb.remote_tmp_path)}",
            "",
            "[capture.stream]",
            f"url = {_toml_str(c.stream.url)}",
            f"input_format = {_toml_str(c.stream.input_format)}",
            f"input_args = {_toml_str_list(c.stream.input_args)}",
            f"reencode = {_toml_bool(c.stream.reencode)}",
            "",
            "[capture.command]",
            f"argv = {_toml_str_list(c.command.argv)}",
            f"timeout_seconds = {c.command.timeout_seconds}",
            "",
            "[capture.fixture]",
            f"source_path = {_toml_str(c.fixture.source_path)}",
            "",
            "[storage]",
            f"backend = {_toml_str(s.backend)}",
            f"upload_sidecar = {_toml_bool(s.upload_sidecar)}",
            f"generate_fcpxml = {_toml_bool(s.generate_fcpxml)}",
            f"max_attempts = {s.max_attempts}",
            f"retry_base_seconds = {s.retry_base_seconds}",
            f"retry_max_seconds = {s.retry_max_seconds}",
            "",
            "[storage.local_dir]",
            f"dest_dir = {_toml_str(str(s.local_dir.dest_dir))}",
            "",
            "[storage.gdrive]",
            f"gdrive_bin = {_toml_str(s.gdrive.gdrive_bin)}",
            f"folder_id = {_toml_str(s.gdrive.folder_id)}",
            f"timeout_seconds = {s.gdrive.timeout_seconds}",
            "",
            "[storage.http]",
            f"url = {_toml_str(s.http.url)}",
            f"method = {_toml_str(s.http.method)}",
            f"headers = {_toml_inline_str_table(s.http.headers)}",
            f"bearer_token = {_toml_str(s.http.bearer_token)}",
            f"timeout_seconds = {s.http.timeout_seconds}",
            f"expected_statuses = {_toml_int_list(s.http.expected_statuses)}",
            "",
            "[storage.command]",
            f"argv = {_toml_str_list(s.command.argv)}",
            f"timeout_seconds = {s.command.timeout_seconds}",
            "",
            "[server]",
            f"host = {_toml_str(srv.host)}",
            f"port = {srv.port}",
            f"auth_token = {_toml_str(srv.auth_token)}",
            f"retry_interval_seconds = {srv.retry_interval_seconds}",
            "",
            "[clip30]",
            f"usb_root = {_toml_str(c30.usb_root)}",
            f"out_dir = {_toml_str(str(c30.out_dir))}",
            f"clip_seconds = {c30.clip_seconds}",
            f"post_pad_seconds = {c30.post_pad_seconds}",
            f"poll_interval_seconds = {c30.poll_interval_seconds}",
            f"settle_ms = {c30.settle_ms}",
            f"push_url = {_toml_str(c30.push_url)}",
            f"push_token = {_toml_str(c30.push_token)}",
            f"gateway_port = {c30.gateway_port}",
            f"gateway_iface = {_toml_str(c30.gateway_iface)}",
            f"push_command_argv = {_toml_str_list(c30.push_command_argv)}",
            f"push_timeout_seconds = {c30.push_timeout_seconds}",
            "",
        ]
    )
