"""Data models, status enums, and UTC timestamp helpers for tesla-livecam."""

from __future__ import annotations

import re
import sqlite3
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal

from tesla_livecam.errors import ConfigError


class JobStatus(StrEnum):
    """Lifecycle states of a capture/upload job."""

    CAPTURED = "captured"
    UPLOADING = "uploading"
    UPLOADED = "uploaded"
    PENDING_RETRY = "pending_retry"
    FAILED = "failed"


VALID_JOB_STATUSES: tuple[str, ...] = tuple(status.value for status in JobStatus)

CAMERA_ANGLE_PRESETS: tuple[str, ...] = (
    "all",
    "front",
    "rear",
    "left_pillar",
    "right_pillar",
    "cabin",
)
CAMERA_TAG_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def normalize_camera_name(raw: str | None) -> str:
    """Normalize and validate an optional camera angle tag."""
    if raw is None:
        return "all"
    if not isinstance(raw, str):
        raise ConfigError(f"Camera angle must be a string (got {type(raw).__name__})")
    cleaned = raw.strip()
    if not cleaned:
        return "all"
    if not CAMERA_TAG_RE.fullmatch(cleaned):
        raise ConfigError(
            "Camera angle must match ^[A-Za-z0-9_-]{1,64}$ "
            f"(got {cleaned!r}; presets: {', '.join(CAMERA_ANGLE_PRESETS)})"
        )
    return cleaned


def format_iso_utc(dt: datetime) -> str:
    """Format a datetime as an ISO-8601 UTC string (YYYY-MM-DDTHH:MM:SSZ)."""
    utc_dt = dt.astimezone(timezone.utc) if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def utc_now_iso() -> str:
    """Return the current UTC time formatted as YYYY-MM-DDTHH:MM:SSZ."""
    return format_iso_utc(datetime.now(timezone.utc))


def parse_iso_utc(value: str) -> datetime:
    """Parse an ISO-8601 timestamp string into a timezone-aware UTC datetime."""
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    parsed = datetime.fromisoformat(normalized)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@dataclass(slots=True)
class MediaInfo:
    """Validated technical metadata for a captured MP4 file."""

    path: Path
    size_bytes: int
    sha256: str
    duration_seconds: float
    width: int
    height: int
    codec: str
    fps: float
    nb_frames: int
    has_audio: bool = False
    audio_codec: str | None = None
    audio_sample_rate: int | None = None
    audio_channels: int | None = None


@dataclass(slots=True)
class CaptureResult:
    """Outcome of a validated local capture and sidecar creation."""

    media_path: Path
    sidecar_path: Path
    media_info: MediaInfo
    adapter: str
    source_detail: str
    vehicle: str
    created_at: str
    note: str | None = None
    camera: str = "all"
    fcpxml_path: Path | None = None


@dataclass(slots=True)
class UploadResult:
    """Outcome of uploading a recording to a storage backend."""

    backend: str
    remote_id: str | None
    remote_uri: str
    uploaded_at: str
    bytes_uploaded: int
    sidecar_remote_uri: str | None = None
    fcpxml_remote_uri: str | None = None


@dataclass(slots=True)
class JobRecord:
    """Persistent SQLite queue record for a captured recording."""

    id: str
    created_at: str
    updated_at: str
    vehicle: str
    adapter: str
    source_detail: str
    local_path: str
    sidecar_path: str
    filename: str
    sha256: str
    size_bytes: int
    duration_seconds: float
    width: int
    height: int
    codec: str
    fps: float
    nb_frames: int
    status: str
    backend: str
    attempt_count: int
    max_attempts: int
    next_retry_at: str | None
    last_error: str | None
    remote_id: str | None
    remote_uri: str | None
    uploaded_at: str | None
    note: str | None
    camera: str = "all"
    fcpxml_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize the job record to a plain JSON-friendly dictionary."""
        return asdict(self)

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> JobRecord:
        """Construct a JobRecord from a sqlite3.Row."""
        keys = set(row.keys())
        raw_camera = row["camera"] if "camera" in keys else None
        camera = str(raw_camera) if raw_camera is not None and str(raw_camera).strip() else "all"
        fcpxml_path = row["fcpxml_path"] if "fcpxml_path" in keys else None
        return cls(
            id=str(row["id"]),
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
            vehicle=str(row["vehicle"]),
            adapter=str(row["adapter"]),
            source_detail=str(row["source_detail"]),
            local_path=str(row["local_path"]),
            sidecar_path=str(row["sidecar_path"]),
            filename=str(row["filename"]),
            sha256=str(row["sha256"]),
            size_bytes=int(row["size_bytes"]),
            duration_seconds=float(row["duration_seconds"]),
            width=int(row["width"]),
            height=int(row["height"]),
            codec=str(row["codec"]),
            fps=float(row["fps"]),
            nb_frames=int(row["nb_frames"]),
            status=str(row["status"]),
            backend=str(row["backend"]),
            attempt_count=int(row["attempt_count"]),
            max_attempts=int(row["max_attempts"]),
            next_retry_at=row["next_retry_at"],
            last_error=row["last_error"],
            remote_id=row["remote_id"],
            remote_uri=row["remote_uri"],
            uploaded_at=row["uploaded_at"],
            note=row["note"],
            camera=camera,
            fcpxml_path=str(fcpxml_path) if fcpxml_path is not None else None,
        )


@dataclass(slots=True)
class RetrySummary:
    """Summary of a retry pass across pending or failed queue jobs."""

    checked: int = 0
    succeeded: int = 0
    requeued: int = 0
    failed: int = 0
    skipped: int = 0
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize summary to a plain JSON-friendly dictionary."""
        return asdict(self)


@dataclass(slots=True)
class DoctorCheck:
    """Single diagnostic check result emitted by doctor."""

    name: str
    status: Literal["ok", "warn", "fail"]
    required: bool
    detail: str
    hint: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize check to a plain JSON-friendly dictionary."""
        return asdict(self)
