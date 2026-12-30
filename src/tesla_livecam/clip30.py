"""Zero-dependency lossless last-~30s multi-camera Tesla USB extractor and Pixel 11 Pro pusher.

Designed to run both on the Linux workstation and on lightweight USB-gadget SBCs
(`lubaxe/glovebox` on Radxa Cubie A7 or Raspberry Pi Zero 2 W) with pure Python >=3.11
stdlib and zero `ffmpeg` requirement.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import re
import socket
import struct
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Literal

from tesla_livecam.errors import ConfigError, MP4FormatError, UploadError
from tesla_livecam.models import TESLA_USB_CAMERAS, validate_event_id
from tesla_livecam.mp4_slice import (
    ParsedMP4Segment,
    SliceResult,
    fsync_directory,
    is_mp4_ready,
    parse_mp4_segment,
    select_gop_sample_range,
    slice_and_concat_mp4,
    wait_for_mp4_ready,
)
from tesla_livecam.queue import flock_guard

logger = logging.getLogger(__name__)

_SEGMENT_FILE_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2})-([A-Za-z0-9_]+)\.mp4$"
)
_DATE_DIR_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_CAMERA_PRIORITY: dict[str, int] = {cam: i for i, cam in enumerate(TESLA_USB_CAMERAS)}
_MAX_INTER_SEGMENT_GAP_SECONDS = 6.0
_MIN_INTER_SEGMENT_GAP_SECONDS = -2.0

SourceMode = Literal["auto", "events", "saved", "sentry", "recent"]


@dataclass(slots=True)
class UsbCandidateSource:
    """Discovered event folder or RecentClips ring buffer on a Tesla USB drive."""

    event_id: str
    kind: Literal["saved", "sentry", "event_dir", "recent"]
    source_dir: Path
    segment_files: dict[str, dict[str, Path]]  # stamp_str -> {camera: Path}
    event_json_path: Path | None = None


@dataclass(slots=True)
class ExtractedCameraClip:
    """Metadata of a single extracted camera angle inside a ~30s event bundle."""

    camera: str
    filename: str
    output_path: str
    size_bytes: int
    sha256: str
    duration_seconds: float
    width: int
    height: int
    fps: float
    nb_frames: int
    has_sei: bool
    udta_tags: dict[str, str]
    source_segments: list[str]


@dataclass(slots=True)
class ExtractedEventBundle:
    """Complete extracted ~30s multi-camera event bundle ready for Pixel 11 Pro transfer."""

    event_id: str
    source_kind: str
    source_dir: str
    bundle_dir: str
    event_json_path: str
    anchor_mode: Literal["event_timestamp", "tail_fallback"]
    trigger_timestamp: str | None
    window_in_timestamp: str
    window_out_timestamp: str
    clip_timestamp_prefix: str
    duration_seconds: float
    camera_count: int
    clips: list[ExtractedCameraClip] = field(default_factory=list)
    pushed: bool = False
    push_target: str | None = None
    push_error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class Clip30RunSummary:
    """Summary of a `clip30` extraction and optional push pass."""

    discovered: int = 0
    extracted: int = 0
    skipped_existing: int = 0
    skipped_unready: int = 0
    pushed: int = 0
    push_pending: int = 0
    bundles: list[ExtractedEventBundle] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def detect_default_gateway_ip(
    route_path: Path = Path("/proc/net/route"),
    preferred_iface: str = "",
) -> str | None:
    """Detect the active IPv4 default gateway (e.g. Android randomized Wi-Fi Hotspot IP).

    Checks `$GATEWAY_IP` first if set, then parses Linux `/proc/net/route` (`Destination == 00000000`
    and `Flags & RTF_GATEWAY (0x2)`).
    """
    env_gw = os.environ.get("GATEWAY_IP", "").strip()
    if env_gw:
        return env_gw

    if not route_path.is_file():
        return None

    try:
        lines = route_path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None

    want_iface = preferred_iface.strip()
    fallback_ip: str | None = None

    for line in lines[1:]:
        cols = line.split()
        if len(cols) < 4:
            continue
        iface, dest_hex, gw_hex, flags_hex = cols[0], cols[1], cols[2], cols[3]
        if dest_hex != "00000000":
            continue
        try:
            flags = int(flags_hex, 16)
            if not (flags & 0x2):
                continue
            gw_int = int(gw_hex, 16)
            if gw_int == 0:
                continue
            ip_str = socket.inet_ntoa(struct.pack("=I", gw_int))
        except (ValueError, OSError, struct.error):
            continue

        if want_iface and iface == want_iface:
            return ip_str
        if fallback_ip is None:
            fallback_ip = ip_str

    return fallback_ip


def _collect_segments_in_dir(
    directory: Path,
    *,
    allow_date_subdirs: bool = False,
) -> dict[str, dict[str, Path]]:
    grouped: dict[str, dict[str, Path]] = {}
    if not directory.is_dir():
        return grouped

    dirs_to_scan = [directory]
    if allow_date_subdirs:
        try:
            for entry in sorted(directory.iterdir()):
                if entry.is_dir() and _DATE_DIR_RE.fullmatch(entry.name):
                    dirs_to_scan.append(entry)
        except OSError:
            pass

    for scan_dir in dirs_to_scan:
        try:
            entries = sorted(scan_dir.iterdir())
        except OSError:
            continue
        for entry in entries:
            if not entry.is_file() or entry.name.startswith("."):
                continue
            match = _SEGMENT_FILE_RE.fullmatch(entry.name)
            if not match:
                continue
            stamp_str, cam = match.group(1), match.group(2)
            try:
                _parse_stamp(stamp_str)
            except ValueError:
                continue
            grouped.setdefault(stamp_str, {})[cam] = entry

    return grouped


def _sanitize_event_slug(raw_name: str, existing_ids: set[str], suffix_hint: str = "") -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", raw_name.strip()).strip("._")
    if not cleaned:
        cleaned = "event"
    cleaned = cleaned[:110]
    candidate = validate_event_id(cleaned)
    if candidate not in existing_ids:
        existing_ids.add(candidate)
        return candidate
    if suffix_hint:
        hinted = validate_event_id(f"{cleaned}_{suffix_hint}")
        if hinted not in existing_ids:
            existing_ids.add(hinted)
            return hinted
    idx = 2
    while True:
        numbered = validate_event_id(f"{cleaned}_{idx}")
        if numbered not in existing_ids:
            existing_ids.add(numbered)
            return numbered
        idx += 1


def discover_usb_sources(
    usb_root: Path,
    *,
    source_mode: SourceMode = "auto",
    include_recent: bool = False,
    fallback_recent_when_empty: bool = True,
) -> list[UsbCandidateSource]:
    """Discover TeslaCam `SavedClips`, `SentryClips`, `RecentClips`, or direct event folders."""
    root = Path(usb_root).expanduser()
    if not root.is_dir():
        raise ConfigError(f"Tesla USB source directory does not exist: {root}")

    if source_mode not in ("auto", "events", "saved", "sentry", "recent"):
        raise ConfigError(f"Invalid clip30 source_mode: {source_mode!r}")

    teslacam_root = root / "TeslaCam" if (root / "TeslaCam").is_dir() else root
    saved_dir = teslacam_root / "SavedClips"
    sentry_dir = teslacam_root / "SentryClips"
    recent_dir = teslacam_root / "RecentClips"

    has_teslacam_hierarchy = any(d.is_dir() for d in (saved_dir, sentry_dir, recent_dir))
    candidates: list[UsbCandidateSource] = []
    used_ids: set[str] = set()

    if has_teslacam_hierarchy:
        if source_mode in ("auto", "events", "saved") and saved_dir.is_dir():
            for sub in sorted(saved_dir.iterdir()):
                if not sub.is_dir() or sub.name.startswith("."):
                    continue
                segs = _collect_segments_in_dir(sub, allow_date_subdirs=False)
                if not segs:
                    continue
                ev_json = sub / "event.json"
                ev_id = _sanitize_event_slug(sub.name, used_ids, suffix_hint="saved")
                candidates.append(
                    UsbCandidateSource(
                        event_id=ev_id,
                        kind="saved",
                        source_dir=sub,
                        segment_files=segs,
                        event_json_path=ev_json if ev_json.is_file() else None,
                    )
                )

        if source_mode in ("auto", "events", "sentry") and sentry_dir.is_dir():
            for sub in sorted(sentry_dir.iterdir()):
                if not sub.is_dir() or sub.name.startswith("."):
                    continue
                segs = _collect_segments_in_dir(sub, allow_date_subdirs=False)
                if not segs:
                    continue
                ev_json = sub / "event.json"
                ev_id = _sanitize_event_slug(sub.name, used_ids, suffix_hint="sentry")
                candidates.append(
                    UsbCandidateSource(
                        event_id=ev_id,
                        kind="sentry",
                        source_dir=sub,
                        segment_files=segs,
                        event_json_path=ev_json if ev_json.is_file() else None,
                    )
                )

        want_recent = (
            source_mode == "recent"
            or include_recent
            or (
                source_mode == "auto"
                and (
                    (not saved_dir.is_dir() and not sentry_dir.is_dir())
                    or (fallback_recent_when_empty and not candidates)
                )
                and recent_dir.is_dir()
            )
        )
        if want_recent and recent_dir.is_dir():
            segs = _collect_segments_in_dir(recent_dir, allow_date_subdirs=True)
            if segs:
                latest_stamp = max(segs.keys())
                ev_id = _sanitize_event_slug(f"recent_{latest_stamp}", used_ids)
                candidates.append(
                    UsbCandidateSource(
                        event_id=ev_id,
                        kind="recent",
                        source_dir=recent_dir,
                        segment_files=segs,
                        event_json_path=None,
                    )
                )
        return candidates

    # Direct folder mode: either an individual event folder or a RecentClips directory
    direct_segs = _collect_segments_in_dir(root, allow_date_subdirs=True)
    if not direct_segs:
        return []

    ev_json = root / "event.json"
    is_recent_like = (
        source_mode == "recent"
        or (not ev_json.is_file() and "recent" in root.name.lower())
        or (not ev_json.is_file() and any((root / d).is_dir() for d in os.listdir(root) if _DATE_DIR_RE.fullmatch(d)))
    )
    if is_recent_like or not ev_json.is_file():
        latest_stamp = max(direct_segs.keys())
        raw_slug = root.name if ev_json.is_file() else f"recent_{latest_stamp}"
        ev_id = _sanitize_event_slug(raw_slug, used_ids)
        candidates.append(
            UsbCandidateSource(
                event_id=ev_id,
                kind="recent" if not ev_json.is_file() else "event_dir",
                source_dir=root,
                segment_files=direct_segs,
                event_json_path=ev_json if ev_json.is_file() else None,
            )
        )
    else:
        # Extract trailing YYYY-MM-DD_HH-MM-SS from folder name if wrapped (e.g. 02_Full_Sentry_Folder_2026-12-16_16-04-50)
        m_stamp = re.search(r"(\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2})$", root.name)
        raw_slug = m_stamp.group(1) if m_stamp else root.name
        ev_id = _sanitize_event_slug(raw_slug, used_ids)
        candidates.append(
            UsbCandidateSource(
                event_id=ev_id,
                kind="event_dir",
                source_dir=root,
                segment_files=direct_segs,
                event_json_path=ev_json,
            )
        )

    return candidates


def _parse_stamp(stamp_str: str) -> datetime:
    return datetime.strptime(stamp_str, "%Y-%m-%d_%H-%M-%S")


def _parse_event_trigger_dt(
    event_json_path: Path | None,
    earliest_start: datetime,
    latest_end: datetime,
) -> tuple[datetime | None, dict[str, Any]]:
    if event_json_path is None or not event_json_path.is_file():
        return None, {}
    try:
        raw_text = event_json_path.read_text(encoding="utf-8")
        meta = json.loads(raw_text)
    except (OSError, json.JSONDecodeError):
        return None, {}
    if not isinstance(meta, dict):
        return None, {}

    raw_ts = meta.get("timestamp")
    if not isinstance(raw_ts, str) or not raw_ts.strip():
        return None, meta

    cleaned = raw_ts.strip()
    parsed_dt: datetime | None = None
    for fmt in ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d_%H-%M:%S", "%Y-%m-%d_%H-%M-%S", "%Y-%m-%d %H:%M:%S"):
        try:
            parsed_dt = datetime.strptime(cleaned[:19], fmt)
            break
        except ValueError:
            continue

    if parsed_dt is None:
        try:
            iso_str = cleaned[:-1] + "+00:00" if cleaned.endswith("Z") else cleaned
            parsed_dt = datetime.fromisoformat(iso_str).replace(tzinfo=None)
        except ValueError:
            parsed_dt = None

    if parsed_dt is not None:
        if parsed_dt > (latest_end + timedelta(seconds=5)):
            raise _SourceNotFlushedError(
                f"Event trigger timestamp {parsed_dt.isoformat()} is ahead of latest flushed segment {latest_end.isoformat()}"
            )
        if parsed_dt >= (earliest_start - timedelta(minutes=5)):
            return parsed_dt, meta

    return None, meta


def _write_atomic_bytes(dst: Path, content: bytes) -> str:
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_name(f".{dst.name}.part.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    digest = hashlib.sha256(content).hexdigest()
    try:
        with tmp.open("wb") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, dst)
        fsync_directory(dst.parent)
    finally:
        tmp.unlink(missing_ok=True)
    return digest


ORPHAN_TEMP_FILE_RE = re.compile(
    r"^\.?.+\.(?:(?:part|remux|ingest)\.\d+\.[0-9a-f]{8}\.(?:tmp|part(?:\.mp4)?)|\d+\.[0-9a-f]{8}\.tmp)$"
)


def cleanup_stale_part_files(root_dir: Path, *, max_depth: int = 2) -> int:
    """Safely prune orphaned power-loss `.part`/`.remux`/`.ingest` temp files (never touches Syncthing temps)."""
    base = Path(root_dir).expanduser()
    if not base.is_dir():
        return 0
    removed = 0

    def _walk(cur: Path, depth: int) -> None:
        nonlocal removed
        try:
            entries = list(cur.iterdir())
        except OSError:
            return
        for entry in entries:
            name = entry.name
            if name.startswith(".syncthing."):
                continue
            if entry.is_file() and ORPHAN_TEMP_FILE_RE.fullmatch(name):
                try:
                    entry.unlink()
                    removed += 1
                except OSError:
                    pass
            elif entry.is_dir() and not entry.is_symlink() and depth < max_depth:
                _walk(entry, depth + 1)

    _walk(base, 0)
    if removed > 0:
        fsync_directory(base)
    return removed


def _order_cameras(cameras: set[str], allowed_filter: set[str] | None = None) -> list[str]:
    filtered = [c for c in cameras if allowed_filter is None or c in allowed_filter]
    filtered.sort(key=lambda c: (_CAMERA_PRIORITY.get(c, 99), c))
    return filtered


class _SourceNotFlushedError(Exception):
    """Raised when a live USB segment file is still being written/flushed by the vehicle."""


def _wait_for_dir_listing_stable(directory: Path, settle_sec: float) -> float:
    """Wait until `directory` entry names/sizes/mtimes settle across `settle_sec`; return latest mtime."""
    if settle_sec <= 0 or not directory.is_dir():
        try:
            mtimes = [directory.stat().st_mtime]
            mtimes.extend(e.stat().st_mtime for e in directory.iterdir())
            return max(mtimes)
        except OSError:
            return 0.0

    deadline = time.monotonic() + max(1.0, settle_sec * 4.0)
    poll = max(0.02, min(settle_sec, 0.25))
    prev_snap: tuple[tuple[str, int, int], ...] | None = None
    stable_since: float | None = None

    while True:
        now = time.monotonic()
        try:
            snap = tuple(
                sorted(
                    (e.name, st.st_size, st.st_mtime_ns)
                    for e in directory.iterdir()
                    if not e.name.startswith(".")
                    for st in (e.stat(),)
                )
            )
        except OSError as exc:
            raise _SourceNotFlushedError(f"Source directory unreadable while flushing: {directory}") from exc

        if snap == prev_snap:
            if stable_since is not None and (now - stable_since) >= settle_sec:
                max_ns = max((item[2] for item in snap), default=0)
                return max_ns / 1_000_000_000.0
        else:
            prev_snap = snap
            stable_since = now

        if now >= deadline:
            raise _SourceNotFlushedError(f"Source directory still changing during USB flush: {directory}")
        time.sleep(min(poll, max(0.01, deadline - now)))


def extract_candidate_bundle(
    candidate: UsbCandidateSource,
    out_dir: Path,
    *,
    duration_seconds: float = 30.0,
    post_pad_seconds: float = 5.0,
    cameras_filter: set[str] | None = None,
    settle_ms: int = 0,
) -> ExtractedEventBundle:
    """Extract the lossless `+faststart` ~30s multi-camera bundle for `candidate` into `out_dir/<event_id>/`."""
    if not math.isfinite(duration_seconds) or duration_seconds <= 0:
        raise ConfigError(f"duration_seconds must be finite and > 0 (got {duration_seconds})")
    if not math.isfinite(post_pad_seconds) or post_pad_seconds < 0:
        raise ConfigError(f"post_pad_seconds must be finite and >= 0 (got {post_pad_seconds})")

    settle_sec = max(0.0, settle_ms / 1000.0)
    latest_mtime = _wait_for_dir_listing_stable(candidate.source_dir, settle_sec)
    if settle_sec > 0 and candidate.source_dir.is_dir():
        refreshed_segs = _collect_segments_in_dir(
            candidate.source_dir,
            allow_date_subdirs=(candidate.kind == "recent"),
        )
        if refreshed_segs:
            candidate.segment_files = refreshed_segs
        ev_cand = candidate.source_dir / "event.json"
        if candidate.kind != "recent" and ev_cand.is_file():
            candidate.event_json_path = ev_cand

    ordered_stamps = sorted(candidate.segment_files.keys())
    if not ordered_stamps:
        raise MP4FormatError(f"No timestamped camera segments found in {candidate.source_dir}")

    # Check readiness on reference camera of each timestamp to determine exact segment durations.
    seg_timeline: list[tuple[str, datetime, datetime, ParsedMP4Segment]] = []
    for stamp in ordered_stamps:
        cam_map = candidate.segment_files[stamp]
        ordered_cams = _order_cameras(set(cam_map.keys()), cameras_filter)
        if not ordered_cams:
            continue
        ref_cam = ordered_cams[0]
        ref_path = cam_map[ref_cam]
        ready = (
            wait_for_mp4_ready(ref_path, settle_seconds=settle_sec, timeout_seconds=max(1.0, settle_sec * 3))
            if settle_sec > 0
            else is_mp4_ready(ref_path)
        )
        if not ready:
            raise _SourceNotFlushedError(f"Reference segment not yet flushed: {ref_path}")
        parsed_ref = parse_mp4_segment(ref_path)
        start_dt = _parse_stamp(stamp)
        end_dt = start_dt + timedelta(seconds=parsed_ref.duration_seconds)
        seg_timeline.append((stamp, start_dt, end_dt, parsed_ref))

    if not seg_timeline:
        raise MP4FormatError(
            f"No matching camera segments found in {candidate.source_dir} for filter={cameras_filter}"
        )

    # Partition seg_timeline into consecutive chains (preventing stitching across multi-minute parking gaps!).
    chains: list[list[tuple[str, datetime, datetime, ParsedMP4Segment]]] = [[seg_timeline[0]]]
    for item in seg_timeline[1:]:
        prev_end = chains[-1][-1][2]
        gap = (item[1] - prev_end).total_seconds()
        if _MIN_INTER_SEGMENT_GAP_SECONDS <= gap <= _MAX_INTER_SEGMENT_GAP_SECONDS:
            chains[-1].append(item)
        else:
            chains.append([item])

    earliest_dt = seg_timeline[0][1]
    latest_dt = seg_timeline[-1][2]
    trigger_dt, event_meta = _parse_event_trigger_dt(
        candidate.event_json_path, earliest_dt, latest_dt
    )

    if (
        settle_sec > 0
        and trigger_dt is None
        and (candidate.event_json_path is None or not candidate.event_json_path.is_file())
        and candidate.kind in ("saved", "sentry", "event_dir")
    ):
        m_folder_ts = re.search(r"(\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2})$", candidate.source_dir.name)
        if m_folder_ts:
            try:
                folder_dt = _parse_stamp(m_folder_ts.group(1))
            except ValueError:
                folder_dt = None
            if (
                folder_dt is not None
                and latest_dt < (folder_dt - timedelta(seconds=15))
                and latest_mtime > 0
                and (time.time() - latest_mtime) < 30.0
            ):
                raise _SourceNotFlushedError(
                    f"Event folder {candidate.source_dir.name} still flushing segments toward {folder_dt.isoformat()}"
                )

    selected_chain = chains[-1]
    anchor_mode: Literal["event_timestamp", "tail_fallback"] = "tail_fallback"
    if trigger_dt is not None:
        for ch in reversed(chains):
            if (ch[0][1] - timedelta(seconds=5)) <= trigger_dt <= (ch[-1][2] + timedelta(seconds=30)):
                selected_chain = ch
                anchor_mode = "event_timestamp"
                break

    chain_start = selected_chain[0][1]
    chain_end = selected_chain[-1][2]
    if anchor_mode == "event_timestamp" and trigger_dt is not None:
        t_out = min(chain_end, trigger_dt + timedelta(seconds=post_pad_seconds))
        if t_out <= chain_start + timedelta(seconds=0.2):
            t_out = chain_end
            anchor_mode = "tail_fallback"
    else:
        t_out = chain_end

    t_in = max(chain_start, t_out - timedelta(seconds=duration_seconds))

    # Select overlapping segments from `selected_chain`
    overlapping = [
        item
        for item in selected_chain
        if item[2] > (t_in + timedelta(seconds=0.05)) and item[1] < (t_out - timedelta(seconds=0.05))
    ]
    if not overlapping:
        overlapping = [selected_chain[-1]]

    # Collect intersection of available cameras across the overlapping segments (ordered with `front` FIRST!)
    all_candidate_cameras = set(
        _order_cameras(
            set().union(*(set(m.keys()) for m in candidate.segment_files.values())),
            cameras_filter,
        )
    )
    common_cameras_set = set(candidate.segment_files[overlapping[0][0]].keys())
    for stamp, _, _, _ in overlapping[1:]:
        common_cameras_set &= set(candidate.segment_files[stamp].keys())

    if settle_sec > 0:
        present_filtered = set(_order_cameras(common_cameras_set, cameras_filter))
        missing_cams = all_candidate_cameras - present_filtered
        if missing_cams and latest_mtime > 0 and (time.time() - latest_mtime) < 30.0:
            raise _SourceNotFlushedError(
                f"Overlapping segments in {candidate.source_dir.name} still missing camera file(s): {sorted(missing_cams)}"
            )

    if not common_cameras_set:
        # Fallback if a camera only exists in the last overlapping segment (archived offline folder)
        common_cameras_set = set(candidate.segment_files[overlapping[-1][0]].keys())
        overlapping = [overlapping[-1]]

    target_cameras = _order_cameras(common_cameras_set, cameras_filter)
    if not target_cameras:
        raise MP4FormatError(
            f"No cameras matched filter {cameras_filter} in {candidate.source_dir}"
        )

    # Verify flush readiness on ALL selected camera files before writing output
    for stamp, _, _, _ in overlapping:
        for cam in target_cameras:
            fp = candidate.segment_files[stamp][cam]
            ready = (
                wait_for_mp4_ready(fp, settle_seconds=settle_sec, timeout_seconds=max(1.0, settle_sec * 3))
                if settle_sec > 0
                else is_mp4_ready(fp)
            )
            if not ready:
                raise _SourceNotFlushedError(f"Camera segment not yet flushed: {fp}")

    bundle_dir = Path(out_dir).expanduser() / candidate.event_id
    bundle_dir.mkdir(parents=True, exist_ok=True)

    primary_cam = target_cameras[0]
    first_stamp, first_start_dt, _, _ = overlapping[0]
    last_stamp, last_start_dt, _, _ = overlapping[-1]

    raw_first_offset = max(0.0, (t_in - first_start_dt).total_seconds())
    raw_last_end = max(0.1, (t_out - last_start_dt).total_seconds())

    # 1. Plan & slice primary camera (`front`) FIRST to lock exact GOP timestamps & canonical filename prefix!
    primary_plans: list[tuple[ParsedMP4Segment, int, int]] = []
    primary_start_offset_sec = 0.0
    primary_end_offset_sec = 0.0
    for idx, (stamp, _, _, _) in enumerate(overlapping):
        p_seg = parse_mp4_segment(candidate.segment_files[stamp][primary_cam])
        seg_start_sec = raw_first_offset if idx == 0 else 0.0
        seg_end_sec = raw_last_end if idx == len(overlapping) - 1 else None
        s_start, s_end = select_gop_sample_range(
            p_seg,
            start_seconds=seg_start_sec,
            end_seconds=seg_end_sec,
            snap_nearest_start=False,
            snap_nearest_end=False,
        )
        if idx == 0:
            primary_start_offset_sec = p_seg.dts_ticks[s_start] / float(p_seg.media_timescale)
        if idx == len(overlapping) - 1:
            primary_end_offset_sec = p_seg.dts_ticks[s_end] / float(p_seg.media_timescale)
        primary_plans.append((p_seg, s_start, s_end))

    clip_dt = first_start_dt + timedelta(seconds=int(round(primary_start_offset_sec)))
    clip_stamp_prefix = clip_dt.strftime("%Y-%m-%d_%H-%M-%S")

    extracted_clips: list[ExtractedCameraClip] = []
    primary_filename = f"{clip_stamp_prefix}-{primary_cam}.mp4"
    primary_out = bundle_dir / primary_filename
    primary_slice: SliceResult = slice_and_concat_mp4(primary_plans, primary_out)
    extracted_clips.append(
        ExtractedCameraClip(
            camera=primary_cam,
            filename=primary_filename,
            output_path=str(primary_out),
            size_bytes=primary_slice.size_bytes,
            sha256=primary_slice.sha256,
            duration_seconds=primary_slice.duration_seconds,
            width=primary_slice.width,
            height=primary_slice.height,
            fps=primary_slice.fps,
            nb_frames=primary_slice.nb_frames,
            has_sei=primary_slice.sei_summary.has_sei,
            udta_tags=primary_slice.udta_tags,
            source_segments=[ candidate.segment_files[s][primary_cam].name for s, _, _, _ in overlapping ],
        )
    )

    # 2. Write `event.json` right alongside `front` (preserving original Tesla JSON when present!)
    out_event_json = bundle_dir / "event.json"
    if candidate.event_json_path is not None and candidate.event_json_path.is_file():
        _write_atomic_bytes(out_event_json, candidate.event_json_path.read_bytes())
    else:
        synth_meta: dict[str, Any] = {
            "timestamp": t_out.strftime("%Y-%m-%dT%H:%M:%S"),
            "city": primary_slice.udta_tags.get("city", ""),
            "street": primary_slice.udta_tags.get("street", ""),
            "est_lat": (
                f"{primary_slice.sei_summary.last_lat:.4f}"
                if primary_slice.sei_summary.last_lat is not None
                else ""
            ),
            "est_lon": (
                f"{primary_slice.sei_summary.last_lon:.4f}"
                if primary_slice.sei_summary.last_lon is not None
                else ""
            ),
            "reason": "recent_clips_clip30",
            "camera": "0",
        }
        _write_atomic_bytes(out_event_json, (json.dumps(synth_meta, indent=2) + "\n").encode("utf-8"))

    # 3. Slice remaining 5 secondary cameras snapped to primary camera's exact GOP window!
    for sec_cam in target_cameras[1:]:
        sec_plans: list[tuple[ParsedMP4Segment, int, int]] = []
        for idx, (stamp, _, _, _) in enumerate(overlapping):
            c_seg = parse_mp4_segment(candidate.segment_files[stamp][sec_cam])
            seg_start_sec = primary_start_offset_sec if idx == 0 else 0.0
            seg_end_sec = primary_end_offset_sec if idx == len(overlapping) - 1 else None
            s_start, s_end = select_gop_sample_range(
                c_seg,
                start_seconds=seg_start_sec,
                end_seconds=seg_end_sec,
                snap_nearest_start=(idx == 0),
                snap_nearest_end=(idx == len(overlapping) - 1),
            )
            sec_plans.append((c_seg, s_start, s_end))

        sec_filename = f"{clip_stamp_prefix}-{sec_cam}.mp4"
        sec_out = bundle_dir / sec_filename
        sec_slice = slice_and_concat_mp4(sec_plans, sec_out)
        extracted_clips.append(
            ExtractedCameraClip(
                camera=sec_cam,
                filename=sec_filename,
                output_path=str(sec_out),
                size_bytes=sec_slice.size_bytes,
                sha256=sec_slice.sha256,
                duration_seconds=sec_slice.duration_seconds,
                width=sec_slice.width,
                height=sec_slice.height,
                fps=sec_slice.fps,
                nb_frames=sec_slice.nb_frames,
                has_sei=sec_slice.sei_summary.has_sei,
                udta_tags=sec_slice.udta_tags,
                source_segments=[ candidate.segment_files[s][sec_cam].name for s, _, _, _ in overlapping ],
            )
        )

    return ExtractedEventBundle(
        event_id=candidate.event_id,
        source_kind=candidate.kind,
        source_dir=str(candidate.source_dir),
        bundle_dir=str(bundle_dir),
        event_json_path=str(out_event_json),
        anchor_mode=anchor_mode,
        trigger_timestamp=trigger_dt.strftime("%Y-%m-%dT%H:%M:%S") if trigger_dt else None,
        window_in_timestamp=t_in.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3],
        window_out_timestamp=t_out.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3],
        clip_timestamp_prefix=clip_stamp_prefix,
        duration_seconds=primary_slice.duration_seconds,
        camera_count=len(extracted_clips),
        clips=extracted_clips,
    )


def _format_push_url(
    url_template: str,
    *,
    gateway_ip: str | None,
    event_id: str,
    filename: str,
    camera: str,
) -> str:
    if "{gateway_ip}" in url_template:
        if not gateway_ip:
            raise UploadError(
                "clip30 push_url requires {gateway_ip}, but no default gateway was found in /proc/net/route "
                "(is the Pixel 11 Pro Wi-Fi Hotspot connected?)"
            )
        resolved = url_template.replace("{gateway_ip}", gateway_ip)
    else:
        resolved = url_template

    enc_ev = urllib.parse.quote(event_id, safe="")
    enc_fn = urllib.parse.quote(filename, safe="")
    enc_cam = urllib.parse.quote(camera, safe="")

    if "{event_id}" in resolved or "{filename}" in resolved:
        resolved = (
            resolved.replace("{event_id}", enc_ev)
            .replace("{filename}", enc_fn)
            .replace("{camera}", enc_cam)
        )
        return resolved

    parsed = urllib.parse.urlsplit(resolved)
    base_path = parsed.path.rstrip("/")
    new_path = f"{base_path}/{enc_ev}/{enc_fn}"
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, new_path, parsed.query, parsed.fragment)
    )


def _http_put_file(
    target_url: str,
    file_path: Path,
    content_type: str,
    sha256_hex: str,
    bearer_token: str = "",
    timeout_seconds: int = 120,
) -> None:
    file_size = file_path.stat().st_size
    headers: dict[str, str] = {
        "Content-Length": str(file_size),
        "Content-Type": content_type,
        "X-SHA256": sha256_hex,
    }
    if bearer_token.strip():
        headers["Authorization"] = f"Bearer {bearer_token.strip()}"

    try:
        with file_path.open("rb") as fh:
            req = urllib.request.Request(target_url, data=fh, headers=headers, method="PUT")
            with urllib.request.urlopen(req, timeout=timeout_seconds) as resp:
                status = int(resp.status)
                resp.read(4096)
    except urllib.error.HTTPError as exc:
        try:
            body = ""
            try:
                body = exc.read(512).decode("utf-8", errors="replace").strip()
            except Exception:
                pass
            detail = f" ({body})" if body else ""
            raise UploadError(f"HTTP PUT {target_url} failed with {exc.code}{detail}") from exc
        finally:
            exc.close()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise UploadError(f"HTTP PUT {target_url} failed: {exc}") from exc

    if not (200 <= status <= 299):
        raise UploadError(f"HTTP PUT {target_url} returned unexpected status {status}")


def push_bundle_to_phone(
    bundle: ExtractedEventBundle,
    *,
    push_url: str = "",
    push_token: str = "",
    gateway_port: int = 0,
    gateway_iface: str = "",
    push_command_argv: list[str] | None = None,
    timeout_seconds: int = 120,
    route_path: Path = Path("/proc/net/route"),
) -> str | None:
    """Push `bundle` to Pixel 11 Pro ordering `event.json` + `front` FIRST, then 5 secondary cameras."""
    url_tpl = push_url.strip()
    cmd_tpl = list(push_command_argv or [])
    if not url_tpl and gateway_port <= 0 and not cmd_tpl:
        return None

    gateway_ip = detect_default_gateway_ip(route_path=route_path, preferred_iface=gateway_iface)
    if not url_tpl and gateway_port > 0:
        if not gateway_ip:
            raise UploadError(
                f"gateway_port={gateway_port} configured, but no active default gateway IP in {route_path}"
            )
        url_tpl = f"http://{gateway_ip}:{gateway_port}/ingest/{{event_id}}/{{filename}}"

    # Ordered items: event.json FIRST, then front clip, then remaining clips!
    ev_json_path = Path(bundle.event_json_path)
    ordered_items: list[tuple[Path, str, str, str]] = []  # (path, camera, content_type, sha256)
    if ev_json_path.is_file():
        ev_sha = hashlib.sha256(ev_json_path.read_bytes()).hexdigest()
        ordered_items.append((ev_json_path, "meta", "application/json", ev_sha))

    sorted_clips = sorted(
        bundle.clips, key=lambda c: (_CAMERA_PRIORITY.get(c.camera, 99), c.camera)
    )
    for clip in sorted_clips:
        c_path = Path(clip.output_path)
        if not c_path.is_file():
            raise UploadError(f"Extracted clip missing before push: {c_path}")
        ordered_items.append((c_path, clip.camera, "video/mp4", clip.sha256))

    target_desc: list[str] = []

    if url_tpl:
        first_url = ""
        for idx, (f_path, cam, ctype, sha_hex) in enumerate(ordered_items):
            target_url = _format_push_url(
                url_tpl,
                gateway_ip=gateway_ip,
                event_id=bundle.event_id,
                filename=f_path.name,
                camera=cam,
            )
            if idx == 0:
                first_url = target_url
            _http_put_file(
                target_url=target_url,
                file_path=f_path,
                content_type=ctype,
                sha256_hex=sha_hex,
                bearer_token=push_token,
                timeout_seconds=timeout_seconds,
            )
        target_desc.append(first_url or url_tpl)

    if cmd_tpl:
        per_file_mode = any("{file_path}" in tok or "{filename}" in tok for tok in cmd_tpl)
        placeholder_re = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")
        child_env = os.environ.copy()
        if gateway_ip:
            child_env["GATEWAY_IP"] = gateway_ip

        def _exec_cmd(ctx: dict[str, str]) -> None:
            if any("{gateway_ip}" in tok for tok in cmd_tpl) and not gateway_ip:
                raise UploadError(
                    "push_command_argv requires {gateway_ip}, but no default gateway was detected"
                )
            argv: list[str] = []
            for tok in cmd_tpl:
                def _sub(m: re.Match[str]) -> str:
                    k = m.group(1)
                    if k not in ctx:
                        raise ConfigError(f"Unknown placeholder {{{k}}} in clip30 push_command_argv")
                    return ctx[k]

                argv.append(placeholder_re.sub(_sub, tok))
            try:
                proc = subprocess.run(
                    argv,
                    capture_output=True,
                    text=True,
                    shell=False,
                    timeout=timeout_seconds,
                    env=child_env,
                    check=False,
                )
            except subprocess.TimeoutExpired as exc:
                raise UploadError(f"Push command timed out after {timeout_seconds}s: {argv[0]}") from exc
            except OSError as exc:
                raise UploadError(f"Failed executing push command {argv[0]!r}: {exc}") from exc
            if proc.returncode != 0:
                detail = proc.stderr.strip() or proc.stdout.strip() or f"exit {proc.returncode}"
                raise UploadError(f"Push command {argv[0]!r} failed: {detail}")

        if per_file_mode:
            for f_path, cam, _ctype, sha_hex in ordered_items:
                _exec_cmd(
                    {
                        "event_dir": bundle.bundle_dir,
                        "event_id": bundle.event_id,
                        "file_path": str(f_path),
                        "filename": f_path.name,
                        "camera": cam,
                        "sha256": sha_hex,
                        "gateway_ip": gateway_ip or "",
                    }
                )
        else:
            _exec_cmd(
                {
                    "event_dir": bundle.bundle_dir,
                    "event_id": bundle.event_id,
                    "gateway_ip": gateway_ip or "",
                }
            )
        target_desc.append(f"command://{cmd_tpl[0]}")

    return ", ".join(target_desc) if target_desc else None


def _parse_ledger_file(path: Path) -> dict[str, dict[str, Any]] | None:
    if not path.is_file():
        return None
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(raw, dict):
        return None
    events = raw.get("events")
    if not isinstance(events, dict):
        return None
    return {str(k): v for k, v in events.items() if isinstance(v, dict)}


def _load_ledger(ledger_path: Path) -> dict[str, dict[str, Any]]:
    primary = _parse_ledger_file(ledger_path)
    if primary is not None:
        return primary
    bak_path = ledger_path.with_name(f"{ledger_path.name}.bak")
    backup = _parse_ledger_file(bak_path)
    if backup is not None:
        logger.warning("Recovered clip30 ledger from power-loss backup %s", bak_path)
        return backup
    return {}


def _save_ledger(ledger_path: Path, events: dict[str, dict[str, Any]]) -> None:
    payload = (json.dumps({"events": events}, indent=2) + "\n").encode("utf-8")
    if ledger_path.is_file() and _parse_ledger_file(ledger_path) is not None:
        try:
            prev_bytes = ledger_path.read_bytes()
            if prev_bytes:
                _write_atomic_bytes(ledger_path.with_name(f"{ledger_path.name}.bak"), prev_bytes)
        except OSError:
            pass
    _write_atomic_bytes(ledger_path, payload)


def run_clip30_pass(
    usb_root: Path,
    out_dir: Path,
    state_dir: Path,
    *,
    duration_seconds: float = 30.0,
    post_pad_seconds: float = 5.0,
    source_mode: SourceMode = "auto",
    include_recent: bool = False,
    fallback_recent_when_empty: bool = True,
    latest_only: bool = False,
    force_reextract: bool = False,
    cameras_filter: set[str] | None = None,
    settle_ms: int = 0,
    push_url: str = "",
    push_token: str = "",
    gateway_port: int = 0,
    gateway_iface: str = "",
    push_command_argv: list[str] | None = None,
    push_timeout_seconds: int = 120,
    route_path: Path = Path("/proc/net/route"),
) -> Clip30RunSummary:
    """Execute one idempotent discovery, ~30s extraction, and phone push pass."""
    state_root = Path(state_dir).expanduser()
    state_root.mkdir(parents=True, exist_ok=True)
    lock_path = state_root / "clip30.lock"
    ledger_path = state_root / "clip30_state.json"
    push_configured = bool(push_url.strip() or gateway_port > 0 or (push_command_argv and len(push_command_argv) > 0))

    summary = Clip30RunSummary()

    with flock_guard(lock_path):
        pruned_state = cleanup_stale_part_files(state_root, max_depth=1)
        pruned_out = cleanup_stale_part_files(Path(out_dir).expanduser(), max_depth=2)
        if pruned_state or pruned_out:
            logger.info(
                "Pruned %d orphaned temp file(s) after prior interrupted run (state=%d, out=%d)",
                pruned_state + pruned_out,
                pruned_state,
                pruned_out,
            )
        ledger = _load_ledger(ledger_path)
        candidates = discover_usb_sources(
            usb_root,
            source_mode=source_mode,
            include_recent=include_recent,
            fallback_recent_when_empty=fallback_recent_when_empty,
        )
        if latest_only and len(candidates) > 1:
            candidates = [candidates[-1]]
        summary.discovered = len(candidates)

        for cand in candidates:
            existing_entry = ledger.get(cand.event_id)
            bundle_path = Path(out_dir).expanduser() / cand.event_id

            bundle: ExtractedEventBundle | None = None
            already_extracted = (
                not force_reextract
                and existing_entry is not None
                and existing_entry.get("extracted") is True
                and bundle_path.is_dir()
            )

            if already_extracted:
                if not push_configured or existing_entry.get("pushed") is True:
                    summary.skipped_existing += 1
                    continue
                # Rehydrate previously extracted bundle so pending phone push retries automatically!
                raw_bundle = existing_entry.get("bundle")
                if isinstance(raw_bundle, dict):
                    try:
                        clips = [
                            ExtractedCameraClip(**c)
                            for c in raw_bundle.get("clips", [])
                            if isinstance(c, dict)
                        ]
                        bundle = ExtractedEventBundle(
                            event_id=str(raw_bundle["event_id"]),
                            source_kind=str(raw_bundle["source_kind"]),
                            source_dir=str(raw_bundle["source_dir"]),
                            bundle_dir=str(raw_bundle["bundle_dir"]),
                            event_json_path=str(raw_bundle["event_json_path"]),
                            anchor_mode=raw_bundle.get("anchor_mode", "tail_fallback"),
                            trigger_timestamp=raw_bundle.get("trigger_timestamp"),
                            window_in_timestamp=str(raw_bundle.get("window_in_timestamp", "")),
                            window_out_timestamp=str(raw_bundle.get("window_out_timestamp", "")),
                            clip_timestamp_prefix=str(raw_bundle.get("clip_timestamp_prefix", "")),
                            duration_seconds=float(raw_bundle.get("duration_seconds", 0.0)),
                            camera_count=len(clips),
                            clips=clips,
                        )
                    except (KeyError, TypeError, ValueError):
                        bundle = None

            if bundle is None:
                try:
                    bundle = extract_candidate_bundle(
                        cand,
                        out_dir=out_dir,
                        duration_seconds=duration_seconds,
                        post_pad_seconds=post_pad_seconds,
                        cameras_filter=cameras_filter,
                        settle_ms=settle_ms,
                    )
                    summary.extracted += 1
                except _SourceNotFlushedError as exc:
                    logger.debug("Deferring unflushed USB event %s: %s", cand.event_id, exc)
                    summary.skipped_unready += 1
                    continue
                except Exception as exc:
                    msg = f"{cand.event_id}: {exc}"
                    logger.warning("Failed extracting USB event %s", msg)
                    summary.errors.append(msg)
                    continue

            if push_configured:
                try:
                    target = push_bundle_to_phone(
                        bundle,
                        push_url=push_url,
                        push_token=push_token,
                        gateway_port=gateway_port,
                        gateway_iface=gateway_iface,
                        push_command_argv=push_command_argv,
                        timeout_seconds=push_timeout_seconds,
                        route_path=route_path,
                    )
                    bundle.pushed = True
                    bundle.push_target = target
                    bundle.push_error = None
                    summary.pushed += 1
                except ConfigError:
                    raise
                except Exception as exc:
                    err_str = str(exc) or exc.__class__.__name__
                    bundle.pushed = False
                    bundle.push_error = err_str
                    summary.push_pending += 1
                    summary.errors.append(f"push {bundle.event_id}: {err_str}")

            ledger[bundle.event_id] = {
                "extracted": True,
                "pushed": bundle.pushed if push_configured else True,
                "bundle": bundle.to_dict(),
            }
            _save_ledger(ledger_path, ledger)
            summary.bundles.append(bundle)

    return summary


def watch_clip30_loop(
    usb_root: Path,
    out_dir: Path,
    state_dir: Path,
    *,
    poll_interval_seconds: float = 2.0,
    max_iterations: int | None = None,
    **pass_kwargs: Any,
) -> Clip30RunSummary:
    """Continuously poll `usb_root` for new Tesla USB clips and push ~30s bundles to Pixel 11 Pro."""
    pass_kwargs.setdefault("fallback_recent_when_empty", False)
    if not math.isfinite(float(poll_interval_seconds)) or float(poll_interval_seconds) <= 0:
        raise ConfigError(f"poll_interval_seconds must be finite and > 0 (got {poll_interval_seconds})")
    interval = max(0.1, float(poll_interval_seconds))
    aggregate = Clip30RunSummary()
    iteration = 0

    try:
        while True:
            iteration += 1
            if Path(usb_root).expanduser().is_dir():
                res = run_clip30_pass(usb_root, out_dir, state_dir, **pass_kwargs)
                aggregate.discovered = res.discovered
                aggregate.extracted += res.extracted
                aggregate.skipped_existing += res.skipped_existing
                aggregate.skipped_unready += res.skipped_unready
                aggregate.pushed += res.pushed
                aggregate.push_pending = res.push_pending
                aggregate.bundles.extend(res.bundles)
                aggregate.errors.extend(res.errors)
            if max_iterations is not None and iteration >= max_iterations:
                break
            time.sleep(interval)
    except KeyboardInterrupt:
        logger.info("Stopping tesla-livecam clip30 watch loop")

    return aggregate
