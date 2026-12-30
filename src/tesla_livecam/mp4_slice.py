"""Pure-Python stdlib ISO-BMFF / MP4 parser, GOP-aligned faststart slicer/concatenator,
`udta` tag reader, and `0x424242` H.264 SEI Protobuf telemetry extractor.

Designed for zero external runtime dependencies so `tesla-livecam clip30` runs natively on
`lubaxe/glovebox` SBC images (Radxa Cubie A7 / Raspberry Pi Zero 2 W) without `ffmpeg`,
while preserving 100% of video bits, `udta` city/street tags, and H.264 SEI NAL units.
"""

from __future__ import annotations

import hashlib
import math
import mmap
import os
import struct
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from tesla_livecam.errors import MP4FormatError

_STREAM_COPY_CHUNK = 1024 * 1024
_MAX_TOP_LEVEL_BOXES = 4096
_MAX_CHILD_BOXES = 16384
_MAX_MP4_SAMPLES = 2_000_000
_MAX_VALID_SPEED_MPS = 150.0
_MAX_VALID_ACCEL_MPS2 = 200.0
_MAX_VALID_STEERING_DEG = 1080.0


def fsync_directory(directory: Path) -> None:
    """Best-effort POSIX parent-directory fsync so atomic os.replace() survives sudden power loss."""
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    try:
        fd = os.open(str(directory), dir_flags)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
_GEAR_NAMES: dict[int, str] = {
    0: "PARK",
    1: "DRIVE",
    2: "REVERSE",
    3: "NEUTRAL",
}
_AUTOPILOT_NAMES: dict[int, str] = {
    0: "NONE",
    1: "SELF_DRIVING",
    2: "AUTOSTEER",
    3: "TACC",
}
_UDTA_KEY_MAP: dict[bytes, str] = {
    b"\xa9nam": "title",
    b"\xa9cmt": "comment",
    b"\xa9ART": "artist",
    b"\xa9day": "date",
    b"\xa9too": "encoder",
}


@dataclass(slots=True, frozen=True)
class BoxHeader:
    """ISO-BMFF box header position and dimensions."""

    box_type: bytes
    offset: int
    size: int
    header_size: int

    @property
    def payload_offset(self) -> int:
        return self.offset + self.header_size

    @property
    def payload_size(self) -> int:
        return self.size - self.header_size

    @property
    def end_offset(self) -> int:
        return self.offset + self.size


@dataclass(slots=True)
class SeiTelemetrySummary:
    """Aggregated summary of Tesla `0x424242...69` H.264 SEI Protobuf telemetry."""

    has_sei: bool = False
    sei_frame_count: int = 0
    total_frames: int = 0
    version: int | None = None
    gear_states: list[str] = field(default_factory=list)
    autopilot_states: list[str] = field(default_factory=list)
    max_speed_mps: float | None = None
    max_speed_mph: float | None = None
    min_steering_deg: float | None = None
    max_steering_deg: float | None = None
    brake_applied_frames: int = 0
    blinker_left_frames: int = 0
    blinker_right_frames: int = 0
    first_lat: float | None = None
    first_lon: float | None = None
    last_lat: float | None = None
    last_lon: float | None = None
    heading_deg: float | None = None
    peak_accel_mps2: float | None = None
    corrupt_sei_frames: int = 0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class ParsedMP4Segment:
    """Parsed metadata and sample index table of a single-video-track MP4 segment."""

    path: Path
    file_size: int
    is_faststart: bool
    num_tracks: int
    ftyp_box: bytes
    moov_box: bytes
    mvhd_box: bytes
    trak_box: bytes
    tkhd_box: bytes
    mdhd_box: bytes
    hdlr_box: bytes
    vmhd_box: bytes
    dinf_box: bytes
    stsd_box: bytes
    stsd_entry: bytes
    avcc_box: bytes | None
    nal_length_size: int
    has_edts: bool
    trak_udta_boxes: list[bytes]
    moov_udta_boxes: list[bytes]
    udta_tags: dict[str, str]
    codec: str
    width: int
    height: int
    movie_timescale: int
    movie_duration: int
    media_timescale: int
    media_duration: int
    creation_time_1904: int
    sample_deltas: list[int]
    dts_ticks: list[int]
    sync_sample_indices: list[int]  # 0-based indices
    ctts_offsets: list[int] | None
    samples: list[tuple[int, int]]  # (file_offset, byte_size)

    @property
    def sample_count(self) -> int:
        return len(self.samples)

    @property
    def duration_seconds(self) -> float:
        if self.media_timescale <= 0:
            return 0.0
        return self.dts_ticks[-1] / float(self.media_timescale)

    @property
    def fps(self) -> float:
        dur = self.duration_seconds
        if dur <= 0.0 or not self.samples:
            return 0.0
        return round(len(self.samples) / dur, 4)


@dataclass(slots=True)
class SliceResult:
    """Metadata of an output MP4 produced by `slice_and_concat_mp4` / `slice_mp4_gop`."""

    output_path: Path
    size_bytes: int
    sha256: str
    duration_seconds: float
    actual_start_seconds: float
    actual_end_seconds: float
    width: int
    height: int
    codec: str
    fps: float
    nb_frames: int
    udta_tags: dict[str, str]
    sei_summary: SeiTelemetrySummary

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["output_path"] = str(self.output_path)
        return payload


def _iter_boxes_in_bytes(
    buf: bytes | memoryview,
    start: int = 0,
    end: int | None = None,
) -> list[BoxHeader]:
    limit = len(buf) if end is None else end
    if start < 0 or limit > len(buf) or start > limit:
        raise MP4FormatError("Invalid buffer bounds while parsing MP4 boxes")
    boxes: list[BoxHeader] = []
    pos = start
    while pos < limit:
        if len(boxes) >= _MAX_CHILD_BOXES:
            raise MP4FormatError(f"Excessive MP4 child box count (>{_MAX_CHILD_BOXES})")
        if pos + 8 > limit:
            raise MP4FormatError(f"Truncated MP4 box header at offset {pos}")
        raw_size, box_type = struct.unpack_from(">I4s", buf, pos)
        hdr_size = 8
        if raw_size == 1:
            if pos + 16 > limit:
                raise MP4FormatError(f"Truncated 64-bit MP4 box header at offset {pos}")
            box_size = struct.unpack_from(">Q", buf, pos + 8)[0]
            hdr_size = 16
        elif raw_size == 0:
            box_size = limit - pos
        else:
            box_size = raw_size

        if box_size < hdr_size or pos + box_size > limit:
            raise MP4FormatError(
                f"Invalid MP4 box {box_type!r} size={box_size} at offset {pos} (limit={limit})"
            )
        boxes.append(BoxHeader(box_type=box_type, offset=pos, size=box_size, header_size=hdr_size))
        pos += box_size
    return boxes


def scan_top_level_boxes(path: Path) -> list[BoxHeader]:
    """Scan top-level MP4 boxes by seeking over payloads without loading `mdat` into RAM."""
    target = Path(path)
    try:
        file_size = target.stat().st_size
    except OSError as exc:
        raise MP4FormatError(f"Cannot stat MP4 file {target}: {exc}") from exc

    if file_size < 16:
        raise MP4FormatError(f"MP4 file too small ({file_size} bytes): {target}")

    boxes: list[BoxHeader] = []
    pos = 0
    try:
        with target.open("rb") as fh:
            while pos < file_size:
                if len(boxes) >= _MAX_TOP_LEVEL_BOXES:
                    raise MP4FormatError(
                        f"Excessive top-level MP4 box count (>{_MAX_TOP_LEVEL_BOXES}) in {target}"
                    )
                if pos + 8 > file_size:
                    raise MP4FormatError(
                        f"Truncated top-level MP4 box header at offset {pos} in {target}"
                    )
                fh.seek(pos)
                hdr = fh.read(16)
                if len(hdr) < 8:
                    raise MP4FormatError(f"Unexpected EOF reading box header at {pos} in {target}")
                raw_size, box_type = struct.unpack(">I4s", hdr[:8])
                hdr_size = 8
                if raw_size == 1:
                    if len(hdr) < 16:
                        raise MP4FormatError(
                            f"Truncated 64-bit box header at {pos} in {target}"
                        )
                    box_size = struct.unpack(">Q", hdr[8:16])[0]
                    hdr_size = 16
                elif raw_size == 0:
                    box_size = file_size - pos
                else:
                    box_size = raw_size

                if box_size < hdr_size or pos + box_size > file_size:
                    raise MP4FormatError(
                        f"Truncated or invalid top-level box {box_type!r} (size={box_size}) at {pos} in {target}"
                    )
                boxes.append(
                    BoxHeader(
                        box_type=box_type,
                        offset=pos,
                        size=box_size,
                        header_size=hdr_size,
                    )
                )
                pos += box_size
    except OSError as exc:
        raise MP4FormatError(f"I/O error scanning MP4 boxes in {target}: {exc}") from exc

    if pos != file_size:
        raise MP4FormatError(f"Top-level boxes did not align with EOF in {target}")
    return boxes


def is_faststart_mp4(path: Path) -> bool:
    """Return True iff `path` is a valid MP4 with `moov` positioned before `mdat`."""
    try:
        boxes = scan_top_level_boxes(path)
    except MP4FormatError:
        return False
    moov_off: int | None = None
    mdat_off: int | None = None
    for b in boxes:
        if b.box_type == b"moov" and moov_off is None:
            moov_off = b.offset
        elif b.box_type == b"mdat" and mdat_off is None and b.payload_size > 0:
            mdat_off = b.offset
    return moov_off is not None and mdat_off is not None and moov_off < mdat_off


def is_mp4_ready(path: Path, *, min_bytes: int = 64) -> bool:
    """Return True iff `path` is non-empty, completely flushed to EOF, and has valid `moov`+`mdat`."""
    target = Path(path)
    try:
        if not target.is_file() or target.stat().st_size < min_bytes:
            return False
        seg = parse_mp4_segment(target)
    except (MP4FormatError, OSError):
        return False
    return seg.sample_count > 0 and seg.duration_seconds > 0.0


def wait_for_mp4_ready(
    path: Path,
    *,
    settle_seconds: float = 0.25,
    timeout_seconds: float = 5.0,
) -> bool:
    """Wait until `path` has stable `(size, mtime_ns)` across `settle_seconds` and passes `is_mp4_ready`."""
    target = Path(path)
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    poll = max(0.02, min(settle_seconds, 0.25)) if settle_seconds > 0 else 0.0

    prev_sig: tuple[int, int] | None = None
    stable_since: float | None = None

    while True:
        now = time.monotonic()
        try:
            st = target.stat()
            sig = (st.st_size, st.st_mtime_ns)
        except OSError:
            sig = (-1, -1)

        if sig[0] > 0:
            if settle_seconds <= 0:
                if is_mp4_ready(target):
                    return True
            else:
                if sig == prev_sig:
                    if stable_since is not None and (now - stable_since) >= settle_seconds:
                        if is_mp4_ready(target):
                            return True
                else:
                    prev_sig = sig
                    stable_since = now

        if now >= deadline:
            return False
        time.sleep(min(poll or 0.05, max(0.01, deadline - now)))


def _make_box(box_type: bytes, payload: bytes) -> bytes:
    total = 8 + len(payload)
    if total < 2**32:
        return struct.pack(">I4s", total, box_type) + payload
    return struct.pack(">I4sQ", 1, box_type, 16 + len(payload)) + payload


def extract_udta_tags_from_boxes(udta_boxes: list[bytes]) -> dict[str, str]:
    """Extract UTF-8 `udta -> meta -> ilst` metadata tags (`title`, `comment`, `city`, `street`)."""
    tags: dict[str, str] = {}
    for udta in udta_boxes:
        try:
            top = _iter_boxes_in_bytes(udta, 0, len(udta))
            if not top or top[0].box_type != b"udta":
                continue
            children = _iter_boxes_in_bytes(udta, top[0].payload_offset, top[0].end_offset)
            for child in children:
                if child.box_type != b"meta" or child.payload_size < 4:
                    continue
                meta_children = _iter_boxes_in_bytes(
                    udta, child.payload_offset + 4, child.end_offset
                )
                for mchild in meta_children:
                    if mchild.box_type != b"ilst":
                        continue
                    items = _iter_boxes_in_bytes(
                        udta, mchild.payload_offset, mchild.end_offset
                    )
                    for item in items:
                        mapped_key = _UDTA_KEY_MAP.get(item.box_type)
                        if mapped_key is None:
                            continue
                        data_boxes = _iter_boxes_in_bytes(
                            udta, item.payload_offset, item.end_offset
                        )
                        for dbox in data_boxes:
                            if dbox.box_type == b"data" and dbox.payload_size >= 8:
                                raw_val = udta[dbox.payload_offset + 8 : dbox.end_offset]
                                text = raw_val.decode("utf-8", errors="replace").strip("\x00").strip()
                                if text:
                                    tags[mapped_key] = text
        except MP4FormatError:
            continue

    if "title" in tags and "city" not in tags and "Live-Cam" not in tags["title"]:
        tags["city"] = tags["title"]
    if (
        "comment" in tags
        and "street" not in tags
        and not tags["comment"].startswith("camera=")
    ):
        tags["street"] = tags["comment"]
    return tags


def extract_mp4_udta_tags(path: Path) -> dict[str, str]:
    """Read `udta` tags (`title`, `comment`, `city`, `street`, etc.) from an MP4 file."""
    seg = parse_mp4_segment(path)
    return dict(seg.udta_tags)


def parse_mp4_segment(path: Path) -> ParsedMP4Segment:
    """Parse an MP4 file's `moov` hierarchy and build its exact per-sample table."""
    target = Path(path)
    top_boxes = scan_top_level_boxes(target)
    file_size = target.stat().st_size

    ftyp_hdr: BoxHeader | None = None
    moov_hdr: BoxHeader | None = None
    mdat_hdr: BoxHeader | None = None
    for b in top_boxes:
        if b.box_type == b"ftyp" and ftyp_hdr is None:
            ftyp_hdr = b
        elif b.box_type == b"moov" and moov_hdr is None:
            moov_hdr = b
        elif b.box_type == b"mdat" and mdat_hdr is None and b.payload_size > 0:
            mdat_hdr = b

    if moov_hdr is None or mdat_hdr is None:
        raise MP4FormatError(f"MP4 missing required moov or non-empty mdat box: {target}")
    if moov_hdr.size > 64 * 1024 * 1024:
        raise MP4FormatError(f"Refusing oversized moov box ({moov_hdr.size} bytes) in {target}")

    try:
        with target.open("rb") as fh:
            if ftyp_hdr is not None:
                fh.seek(ftyp_hdr.offset)
                ftyp_box = fh.read(ftyp_hdr.size)
            else:
                ftyp_box = _make_box(b"ftyp", b"mp42\x00\x00\x00\x00mp42isom")
            fh.seek(moov_hdr.offset)
            moov_box = fh.read(moov_hdr.size)
    except OSError as exc:
        raise MP4FormatError(f"Failed reading moov/ftyp from {target}: {exc}") from exc

    if len(moov_box) != moov_hdr.size:
        raise MP4FormatError(f"Incomplete moov read in {target}")

    moov_children = _iter_boxes_in_bytes(moov_box, moov_hdr.header_size, len(moov_box))
    mvhd_box: bytes | None = None
    moov_udta_boxes: list[bytes] = []
    trak_boxes: list[bytes] = []

    for child in moov_children:
        raw_child = moov_box[child.offset : child.end_offset]
        if child.box_type == b"mvhd" and mvhd_box is None:
            mvhd_box = raw_child
        elif child.box_type == b"trak":
            trak_boxes.append(raw_child)
        elif child.box_type == b"udta":
            moov_udta_boxes.append(raw_child)

    if mvhd_box is None or len(mvhd_box) < 28:
        raise MP4FormatError(f"MP4 moov missing valid mvhd box in {target}")
    if not trak_boxes:
        raise MP4FormatError(f"MP4 moov contains no trak boxes in {target}")

    mvhd_ver = mvhd_box[8]
    if mvhd_ver == 0:
        creation_1904, _, movie_timescale, movie_duration = struct.unpack_from(">IIII", mvhd_box, 12)
    elif mvhd_ver == 1 and len(mvhd_box) >= 40:
        creation_1904, _, movie_timescale, movie_duration = struct.unpack_from(">QQIQ", mvhd_box, 12)
    else:
        raise MP4FormatError(f"Unsupported mvhd version {mvhd_ver} in {target}")
    if movie_timescale <= 0:
        raise MP4FormatError(f"Invalid movie_timescale={movie_timescale} in {target}")

    # Locate the first video track (`hdlr` handler_type == b"vide").
    selected_trak: bytes | None = None
    tkhd_box: bytes | None = None
    mdhd_box: bytes | None = None
    hdlr_box: bytes | None = None
    vmhd_box: bytes | None = None
    dinf_box: bytes | None = None
    stbl_box: bytes | None = None
    has_edts = False
    trak_udta_boxes: list[bytes] = []

    for cand_trak in trak_boxes:
        t_top = _iter_boxes_in_bytes(cand_trak, 0, len(cand_trak))[0]
        t_children = _iter_boxes_in_bytes(cand_trak, t_top.payload_offset, t_top.end_offset)
        c_tkhd: bytes | None = None
        c_mdia: BoxHeader | None = None
        c_edts = False
        c_udtas: list[bytes] = []
        for tc in t_children:
            if tc.box_type == b"tkhd":
                c_tkhd = cand_trak[tc.offset : tc.end_offset]
            elif tc.box_type == b"edts":
                c_edts = True
            elif tc.box_type == b"mdia":
                c_mdia = tc
            elif tc.box_type == b"udta":
                c_udtas.append(cand_trak[tc.offset : tc.end_offset])

        if c_tkhd is None or c_mdia is None:
            continue
        mdia_children = _iter_boxes_in_bytes(cand_trak, c_mdia.payload_offset, c_mdia.end_offset)
        c_mdhd: bytes | None = None
        c_hdlr: bytes | None = None
        c_minf: BoxHeader | None = None
        for mc in mdia_children:
            if mc.box_type == b"mdhd":
                c_mdhd = cand_trak[mc.offset : mc.end_offset]
            elif mc.box_type == b"hdlr":
                c_hdlr = cand_trak[mc.offset : mc.end_offset]
            elif mc.box_type == b"minf":
                c_minf = mc
        if c_hdlr is None or len(c_hdlr) < 20:
            continue
        handler_type = c_hdlr[16:20]
        if handler_type != b"vide":
            continue
        if c_mdhd is None or c_minf is None:
            raise MP4FormatError(f"Video track missing mdhd or minf in {target}")

        minf_children = _iter_boxes_in_bytes(cand_trak, c_minf.payload_offset, c_minf.end_offset)
        c_vmhd: bytes | None = None
        c_dinf: bytes | None = None
        c_stbl: bytes | None = None
        for mfc in minf_children:
            if mfc.box_type == b"vmhd":
                c_vmhd = cand_trak[mfc.offset : mfc.end_offset]
            elif mfc.box_type == b"dinf":
                c_dinf = cand_trak[mfc.offset : mfc.end_offset]
            elif mfc.box_type == b"stbl":
                c_stbl = cand_trak[mfc.offset : mfc.end_offset]

        if c_stbl is None or c_dinf is None:
            raise MP4FormatError(f"Video track minf missing stbl or dinf in {target}")

        selected_trak = cand_trak
        tkhd_box = c_tkhd
        mdhd_box = c_mdhd
        hdlr_box = c_hdlr
        vmhd_box = c_vmhd or _make_box(b"vmhd", b"\x00\x00\x00\x01\x00\x00\x00\x00\x00\x00\x00\x00")
        dinf_box = c_dinf
        stbl_box = c_stbl
        has_edts = c_edts
        trak_udta_boxes = c_udtas
        break

    if (
        selected_trak is None
        or tkhd_box is None
        or mdhd_box is None
        or hdlr_box is None
        or vmhd_box is None
        or dinf_box is None
        or stbl_box is None
    ):
        raise MP4FormatError(f"No valid video track ('vide') found in {target}")

    if len(tkhd_box) < 12:
        raise MP4FormatError(f"Truncated tkhd box in {target}")
    tkhd_ver = tkhd_box[8]
    if (tkhd_ver == 0 and len(tkhd_box) < 32) or (tkhd_ver == 1 and len(tkhd_box) < 44) or tkhd_ver not in (0, 1):
        raise MP4FormatError(f"Unsupported or truncated tkhd version {tkhd_ver} in {target}")

    if len(mdhd_box) < 12:
        raise MP4FormatError(f"Truncated mdhd box in {target}")
    mdhd_ver = mdhd_box[8]
    if mdhd_ver == 0 and len(mdhd_box) >= 28:
        _, _, media_timescale, media_duration = struct.unpack_from(">IIII", mdhd_box, 12)
    elif mdhd_ver == 1 and len(mdhd_box) >= 40:
        _, _, media_timescale, media_duration = struct.unpack_from(">QQIQ", mdhd_box, 12)
    else:
        raise MP4FormatError(f"Unsupported mdhd version {mdhd_ver} in {target}")
    if media_timescale <= 0:
        raise MP4FormatError(f"Invalid media_timescale={media_timescale} in {target}")

    stbl_top = _iter_boxes_in_bytes(stbl_box, 0, len(stbl_box))[0]
    stbl_children = _iter_boxes_in_bytes(stbl_box, stbl_top.payload_offset, stbl_top.end_offset)
    stbl_map: dict[bytes, bytes] = {}
    for sc in stbl_children:
        if sc.box_type not in stbl_map:
            stbl_map[sc.box_type] = stbl_box[sc.offset : sc.end_offset]

    for req in (b"stsd", b"stts", b"stsc", b"stsz"):
        if req not in stbl_map:
            raise MP4FormatError(f"Video stbl missing required {req.decode('ascii')} box in {target}")
    if b"stco" not in stbl_map and b"co64" not in stbl_map:
        raise MP4FormatError(f"Video stbl missing stco/co64 chunk offset box in {target}")

    # Parse stsd (SampleDescriptionBox)
    stsd_box = stbl_map[b"stsd"]
    if len(stsd_box) < 16 + 86:
        raise MP4FormatError(f"Truncated video stsd box in {target}")
    stsd_entry_count = struct.unpack_from(">I", stsd_box, 12)[0]
    if stsd_entry_count < 1:
        raise MP4FormatError(f"Empty stsd box in {target}")
    stsd_entries = _iter_boxes_in_bytes(stsd_box, 16, len(stsd_box))
    if not stsd_entries:
        raise MP4FormatError(f"No sample description entries in stsd of {target}")
    first_entry_hdr = stsd_entries[0]
    stsd_entry = stsd_box[first_entry_hdr.offset : first_entry_hdr.end_offset]
    if len(stsd_entry) < 86:
        raise MP4FormatError(f"Truncated VisualSampleEntry in {target}")
    codec = first_entry_hdr.box_type.decode("latin1", errors="replace").strip()
    width, height = struct.unpack_from(">HH", stsd_entry, 32)
    if width <= 0 or height <= 0:
        raise MP4FormatError(f"Invalid video dimensions {width}x{height} in {target}")

    avcc_box: bytes | None = None
    nal_length_size = 4
    if len(stsd_entry) > 86:
        for sub in _iter_boxes_in_bytes(stsd_entry, 86, len(stsd_entry)):
            if sub.box_type == b"avcC":
                avcc_box = stsd_entry[sub.offset : sub.end_offset]
                if sub.payload_size >= 5:
                    nal_length_size = (stsd_entry[sub.payload_offset + 4] & 0x03) + 1
                break

    # Parse stsz (SampleSizeBox)
    stsz_box = stbl_map[b"stsz"]
    if len(stsz_box) < 20:
        raise MP4FormatError(f"Truncated stsz box in {target}")
    fixed_sample_size, sample_count = struct.unpack_from(">II", stsz_box, 12)
    if sample_count <= 0:
        raise MP4FormatError(f"MP4 video track has 0 samples in {target}")
    if sample_count > _MAX_MP4_SAMPLES:
        raise MP4FormatError(
            f"MP4 video track sample_count={sample_count} exceeds safety cap ({_MAX_MP4_SAMPLES}) in {target}"
        )
    if fixed_sample_size > 0:
        sample_sizes = [fixed_sample_size] * sample_count
    else:
        if len(stsz_box) < 20 + 4 * sample_count:
            raise MP4FormatError(f"Truncated stsz sample table in {target}")
        sample_sizes = list(struct.unpack_from(f">{sample_count}I", stsz_box, 20))

    # Parse stts (TimeToSampleBox)
    stts_box = stbl_map[b"stts"]
    if len(stts_box) < 16:
        raise MP4FormatError(f"Truncated stts box in {target}")
    stts_count = struct.unpack_from(">I", stts_box, 12)[0]
    if len(stts_box) < 16 + 8 * stts_count:
        raise MP4FormatError(f"Truncated stts entries in {target}")
    sample_deltas: list[int] = []
    pos = 16
    for _ in range(stts_count):
        cnt, delta = struct.unpack_from(">II", stts_box, pos)
        pos += 8
        if delta < 0:
            raise MP4FormatError(f"Negative stts delta in {target}")
        remaining = sample_count - len(sample_deltas)
        if remaining <= 0:
            break
        take = min(cnt, remaining)
        if take > 0:
            sample_deltas.extend([delta] * take)
    if len(sample_deltas) < sample_count:
        pad_delta = sample_deltas[-1] if sample_deltas else max(1, media_timescale // 30)
        sample_deltas.extend([pad_delta] * (sample_count - len(sample_deltas)))

    dts_ticks = [0] * (sample_count + 1)
    acc = 0
    for idx, d in enumerate(sample_deltas):
        acc += d
        dts_ticks[idx + 1] = acc

    # Parse stss (SyncSampleBox); if absent, every sample is a sync sample per ISO-14496-12.
    if b"stss" in stbl_map:
        stss_box = stbl_map[b"stss"]
        if len(stss_box) < 16:
            raise MP4FormatError(f"Truncated stss box in {target}")
        stss_count = struct.unpack_from(">I", stss_box, 12)[0]
        if stss_count > _MAX_MP4_SAMPLES:
            raise MP4FormatError(
                f"MP4 stss_count={stss_count} exceeds safety cap ({_MAX_MP4_SAMPLES}) in {target}"
            )
        if len(stss_box) < 16 + 4 * stss_count:
            raise MP4FormatError(f"Truncated stss entries in {target}")
        raw_syncs = struct.unpack_from(f">{stss_count}I", stss_box, 16)
        sync_sample_indices = sorted(
            {s - 1 for s in raw_syncs if 1 <= s <= sample_count}
        )
        if not sync_sample_indices:
            raise MP4FormatError(f"No valid sync samples in stss of {target}")
    else:
        sync_sample_indices = list(range(sample_count))

    # Parse optional ctts (CompositionOffsetBox)
    ctts_offsets: list[int] | None = None
    if b"ctts" in stbl_map:
        ctts_box = stbl_map[b"ctts"]
        if len(ctts_box) < 16:
            raise MP4FormatError(f"Truncated ctts box in {target}")
        ctts_ver = ctts_box[8]
        ctts_count = struct.unpack_from(">I", ctts_box, 12)[0]
        if len(ctts_box) < 16 + 8 * ctts_count:
            raise MP4FormatError(f"Truncated ctts entries in {target}")
        ctts_offsets = []
        entry_fmt = ">Ii" if ctts_ver == 1 else ">II"
        pos = 16
        for _ in range(ctts_count):
            cnt, coff = struct.unpack_from(entry_fmt, ctts_box, pos)
            pos += 8
            # Note: ffmpeg often writes signed composition offsets even with ctts v0; unpack '>Ii' safely if high bit set.
            if ctts_ver == 0 and coff >= 2**31:
                coff -= 2**32
            remaining = sample_count - len(ctts_offsets)
            if remaining <= 0:
                break
            take = min(cnt, remaining)
            if take > 0:
                ctts_offsets.extend([coff] * take)
        if len(ctts_offsets) < sample_count:
            ctts_offsets.extend([0] * (sample_count - len(ctts_offsets)))

    # Parse stco / co64 (ChunkOffsetBox)
    if b"stco" in stbl_map:
        stco_box = stbl_map[b"stco"]
        if len(stco_box) < 16:
            raise MP4FormatError(f"Truncated stco box in {target}")
        chunk_count = struct.unpack_from(">I", stco_box, 12)[0]
        if chunk_count > _MAX_MP4_SAMPLES:
            raise MP4FormatError(
                f"MP4 stco chunk_count={chunk_count} exceeds safety cap ({_MAX_MP4_SAMPLES}) in {target}"
            )
        if len(stco_box) < 16 + 4 * chunk_count:
            raise MP4FormatError(f"Truncated stco entries in {target}")
        chunk_offsets = list(struct.unpack_from(f">{chunk_count}I", stco_box, 16))
    else:
        co64_box = stbl_map[b"co64"]
        if len(co64_box) < 16:
            raise MP4FormatError(f"Truncated co64 box in {target}")
        chunk_count = struct.unpack_from(">I", co64_box, 12)[0]
        if chunk_count > _MAX_MP4_SAMPLES:
            raise MP4FormatError(
                f"MP4 co64 chunk_count={chunk_count} exceeds safety cap ({_MAX_MP4_SAMPLES}) in {target}"
            )
        if len(co64_box) < 16 + 8 * chunk_count:
            raise MP4FormatError(f"Truncated co64 entries in {target}")
        chunk_offsets = list(struct.unpack_from(f">{chunk_count}Q", co64_box, 16))

    if chunk_count <= 0:
        raise MP4FormatError(f"Zero chunks in stco/co64 of {target}")

    # Parse stsc (SampleToChunkBox) and map every sample -> (file_offset, byte_size)
    stsc_box = stbl_map[b"stsc"]
    if len(stsc_box) < 16:
        raise MP4FormatError(f"Truncated stsc box in {target}")
    stsc_count = struct.unpack_from(">I", stsc_box, 12)[0]
    if stsc_count <= 0 or len(stsc_box) < 16 + 12 * stsc_count:
        raise MP4FormatError(f"Invalid or truncated stsc box in {target}")
    stsc_entries: list[tuple[int, int, int]] = []
    pos = 16
    prev_first_chunk = 0
    for _ in range(stsc_count):
        first_chunk, samples_per_chunk, sdi = struct.unpack_from(">III", stsc_box, pos)
        pos += 12
        if first_chunk < 1 or first_chunk <= prev_first_chunk or first_chunk > chunk_count:
            raise MP4FormatError(f"Invalid stsc first_chunk={first_chunk} in {target}")
        if samples_per_chunk <= 0 or samples_per_chunk > _MAX_MP4_SAMPLES:
            raise MP4FormatError(
                f"Invalid stsc samples_per_chunk={samples_per_chunk} in {target}"
            )
        prev_first_chunk = first_chunk
        stsc_entries.append((first_chunk, samples_per_chunk, sdi))

    samples: list[tuple[int, int]] = []
    sample_idx = 0
    for entry_i, (first_chunk, samples_per_chunk, _) in enumerate(stsc_entries):
        next_first = (
            stsc_entries[entry_i + 1][0]
            if entry_i + 1 < len(stsc_entries)
            else chunk_count + 1
        )
        start_c = first_chunk - 1
        end_c = min(chunk_count, next_first - 1)
        for chunk_idx in range(start_c, end_c):
            cur_offset = chunk_offsets[chunk_idx]
            for _ in range(samples_per_chunk):
                if sample_idx >= sample_count:
                    break
                sz = sample_sizes[sample_idx]
                if cur_offset < 0 or sz <= 0 or cur_offset + sz > file_size:
                    raise MP4FormatError(
                        f"Sample {sample_idx} span [{cur_offset}, {cur_offset + sz}) exceeds file_size={file_size} in {target}"
                    )
                samples.append((cur_offset, sz))
                cur_offset += sz
                sample_idx += 1
            if sample_idx >= sample_count:
                break
        if sample_idx >= sample_count:
            break

    if len(samples) != sample_count:
        raise MP4FormatError(
            f"Sample table count mismatch in {target}: stsc resolved {len(samples)} of {sample_count} samples"
        )

    udta_tags = extract_udta_tags_from_boxes([*trak_udta_boxes, *moov_udta_boxes])

    return ParsedMP4Segment(
        path=target,
        file_size=file_size,
        is_faststart=moov_hdr.offset < mdat_hdr.offset,
        num_tracks=len(trak_boxes),
        ftyp_box=ftyp_box,
        moov_box=moov_box,
        mvhd_box=mvhd_box,
        trak_box=selected_trak,
        tkhd_box=tkhd_box,
        mdhd_box=mdhd_box,
        hdlr_box=hdlr_box,
        vmhd_box=vmhd_box,
        dinf_box=dinf_box,
        stsd_box=stsd_box,
        stsd_entry=stsd_entry,
        avcc_box=avcc_box,
        nal_length_size=nal_length_size,
        has_edts=has_edts,
        trak_udta_boxes=trak_udta_boxes,
        moov_udta_boxes=moov_udta_boxes,
        udta_tags=udta_tags,
        codec=codec,
        width=width,
        height=height,
        movie_timescale=movie_timescale,
        movie_duration=movie_duration,
        media_timescale=media_timescale,
        media_duration=media_duration,
        creation_time_1904=creation_1904,
        sample_deltas=sample_deltas,
        dts_ticks=dts_ticks,
        sync_sample_indices=sync_sample_indices,
        ctts_offsets=ctts_offsets,
        samples=samples,
    )


def _unescape_rbsp(nal_bytes: bytes | memoryview) -> bytes:
    """Remove H.264 emulation-prevention bytes (`00 00 03 -> 00 00`)."""
    raw = bytes(nal_bytes)
    if b"\x00\x00\x03" not in raw:
        return raw
    out = bytearray()
    n = len(raw)
    i = 0
    while i < n:
        if i + 2 < n and raw[i] == 0 and raw[i + 1] == 0 and raw[i + 2] == 3:
            out.extend(b"\x00\x00")
            i += 3
        else:
            out.append(raw[i])
            i += 1
    return bytes(out)


def _read_varint(buf: bytes, pos: int) -> tuple[int, int] | None:
    shift = 0
    val = 0
    n = len(buf)
    while pos < n:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7
        if shift > 70:
            return None
    return None


def _decode_tesla_sei_protobuf(pb: bytes) -> dict[str, Any] | None:
    """Decode Tesla `SeiMetadata` Protobuf fields (after `0x42...0x69` signature)."""
    fields: dict[str, Any] = {}
    pos = 0
    n = len(pb)
    while pos < n:
        tag_res = _read_varint(pb, pos)
        if tag_res is None:
            break
        tag, pos = tag_res
        if tag == 0:
            break
        field_num = tag >> 3
        wire_type = tag & 0x07

        if wire_type == 0:  # varint
            val_res = _read_varint(pb, pos)
            if val_res is None:
                break
            val, pos = val_res
            if field_num == 1:
                fields["version"] = int(val)
            elif field_num == 2:
                fields["gear_state"] = int(val)
            elif field_num == 3:
                fields["frame_seq_no"] = int(val)
            elif field_num == 7:
                fields["blinker_on_left"] = bool(val)
            elif field_num == 8:
                fields["blinker_on_right"] = bool(val)
            elif field_num == 9:
                fields["brake_applied"] = bool(val)
            elif field_num == 10:
                fields["autopilot_state"] = int(val)
        elif wire_type == 5:  # 32-bit float LE
            if pos + 4 > n:
                break
            fval = struct.unpack_from("<f", pb, pos)[0]
            pos += 4
            if math.isfinite(fval):
                if field_num == 4:
                    fields["vehicle_speed_mps"] = fval
                elif field_num == 5:
                    fields["accelerator_pedal_position"] = fval
                elif field_num == 6:
                    fields["steering_wheel_angle"] = fval
        elif wire_type == 1:  # 64-bit double LE
            if pos + 8 > n:
                break
            dval = struct.unpack_from("<d", pb, pos)[0]
            pos += 8
            if math.isfinite(dval):
                if field_num == 11:
                    fields["latitude_deg"] = dval
                elif field_num == 12:
                    fields["longitude_deg"] = dval
                elif field_num == 13:
                    fields["heading_deg"] = dval
                elif field_num == 14:
                    fields["accel_x"] = dval
                elif field_num == 15:
                    fields["accel_y"] = dval
                elif field_num == 16:
                    fields["accel_z"] = dval
        elif wire_type == 2:  # length-delimited
            len_res = _read_varint(pb, pos)
            if len_res is None:
                break
            slen, pos = len_res
            if slen < 0 or pos + slen > n:
                break
            pos += slen
        else:
            break
    return fields if fields else None


def _extract_tesla_sei_from_nal(nal_bytes: bytes | memoryview) -> dict[str, Any] | None:
    """Parse an H.264 `nal_unit_type == 6` SEI NAL for Tesla `0x424242...69` telemetry."""
    rbsp = _unescape_rbsp(nal_bytes)
    n = len(rbsp)
    pos = 1  # skip 1-byte NAL header
    while pos + 2 <= n:
        # Read multi-byte SEI payloadType
        payload_type = 0
        while pos < n and rbsp[pos] == 0xFF:
            payload_type += 255
            pos += 1
        if pos >= n:
            break
        payload_type += rbsp[pos]
        pos += 1

        # Read multi-byte SEI payloadSize
        payload_size = 0
        while pos < n and rbsp[pos] == 0xFF:
            payload_size += 255
            pos += 1
        if pos >= n:
            break
        payload_size += rbsp[pos]
        pos += 1

        if payload_size <= 0 or pos + payload_size > n:
            break
        payload = rbsp[pos : pos + payload_size]
        pos += payload_size

        if payload_type == 5 and len(payload) >= 5:
            m = 0
            while m < len(payload) and payload[m] == 0x42:
                m += 1
            if m >= 3 and m < len(payload) and payload[m] == 0x69:
                decoded = _decode_tesla_sei_protobuf(payload[m + 1 :])
                if decoded is not None:
                    return decoded

        if pos < n and rbsp[pos] == 0x80:
            break
    return None


def extract_sei_telemetry(
    path: Path,
    *,
    segment: ParsedMP4Segment | None = None,
    max_frames: int | None = None,
) -> SeiTelemetrySummary:
    """Extract and summarize Tesla `0x424242...69` H.264 SEI telemetry from an MP4 file."""
    try:
        seg = segment if segment is not None else parse_mp4_segment(path)
    except (MP4FormatError, OSError):
        return SeiTelemetrySummary()

    total_frames = seg.sample_count
    if seg.codec != "avc1" or seg.file_size <= 0 or total_frames <= 0:
        return SeiTelemetrySummary(total_frames=total_frames)

    nl_size = seg.nal_length_size
    if nl_size not in (1, 2, 4):
        return SeiTelemetrySummary(total_frames=total_frames)

    sample_slice = seg.samples if max_frames is None else seg.samples[: max(0, max_frames)]
    sei_count = 0
    corrupt_sei_frames = 0
    version: int | None = None
    gears: set[str] = set()
    ap_states: set[str] = set()
    max_speed_mps: float | None = None
    min_steer: float | None = None
    max_steer: float | None = None
    brake_frames = 0
    left_blinker = 0
    right_blinker = 0
    first_lat: float | None = None
    first_lon: float | None = None
    last_lat: float | None = None
    last_lon: float | None = None
    last_heading: float | None = None
    peak_accel: float | None = None

    try:
        with seg.path.open("rb") as fh, mmap.mmap(
            fh.fileno(), 0, access=mmap.ACCESS_READ
        ) as mm:
            mm_len = len(mm)
            for s_off, s_sz in sample_slice:
                if s_off < 0 or s_sz <= 0 or s_off + s_sz > mm_len:
                    corrupt_sei_frames += 1
                    continue
                p = s_off
                end = s_off + s_sz
                while p + nl_size < end:
                    if nl_size == 4:
                        nlen = struct.unpack_from(">I", mm, p)[0]
                    elif nl_size == 2:
                        nlen = struct.unpack_from(">H", mm, p)[0]
                    else:
                        nlen = mm[p]
                    if nlen <= 0 or p + nl_size + nlen > end:
                        corrupt_sei_frames += 1
                        break
                    nal_hdr = mm[p + nl_size]
                    if (nal_hdr & 0x1F) == 6:
                        nal_data = mm[p + nl_size : p + nl_size + nlen]
                        try:
                            decoded = _extract_tesla_sei_from_nal(nal_data)
                        except (ValueError, struct.error, IndexError):
                            corrupt_sei_frames += 1
                            decoded = None
                        if decoded is None:
                            if b"\x42\x42\x42" in nal_data:
                                corrupt_sei_frames += 1
                        else:
                            sei_count += 1
                            if version is None and "version" in decoded:
                                version = decoded["version"]
                            if "gear_state" in decoded:
                                gears.add(_GEAR_NAMES.get(decoded["gear_state"], str(decoded["gear_state"])))
                            if "autopilot_state" in decoded:
                                ap_states.add(
                                    _AUTOPILOT_NAMES.get(
                                        decoded["autopilot_state"], str(decoded["autopilot_state"])
                                    )
                                )
                            if "vehicle_speed_mps" in decoded:
                                spd = float(decoded["vehicle_speed_mps"])
                                if math.isfinite(spd) and 0.0 <= spd <= _MAX_VALID_SPEED_MPS:
                                    if max_speed_mps is None or spd > max_speed_mps:
                                        max_speed_mps = spd
                            if "steering_wheel_angle" in decoded:
                                st = float(decoded["steering_wheel_angle"])
                                if math.isfinite(st) and abs(st) <= _MAX_VALID_STEERING_DEG:
                                    if min_steer is None or st < min_steer:
                                        min_steer = st
                                    if max_steer is None or st > max_steer:
                                        max_steer = st
                            if decoded.get("brake_applied"):
                                brake_frames += 1
                            if decoded.get("blinker_on_left"):
                                left_blinker += 1
                            if decoded.get("blinker_on_right"):
                                right_blinker += 1
                            lat = decoded.get("latitude_deg")
                            lon = decoded.get("longitude_deg")
                            if (
                                lat is not None
                                and lon is not None
                                and math.isfinite(float(lat))
                                and math.isfinite(float(lon))
                                and -90.0 <= float(lat) <= 90.0
                                and -180.0 <= float(lon) <= 180.0
                                and (float(lat) != 0.0 or float(lon) != 0.0)
                            ):
                                if first_lat is None:
                                    first_lat = round(float(lat), 6)
                                    first_lon = round(float(lon), 6)
                                last_lat = round(float(lat), 6)
                                last_lon = round(float(lon), 6)
                            if "heading_deg" in decoded:
                                hdg = float(decoded["heading_deg"])
                                if math.isfinite(hdg) and -360.0 <= hdg <= 720.0:
                                    last_heading = round(hdg % 360.0, 2)
                            if "accel_x" in decoded or "accel_y" in decoded or "accel_z" in decoded:
                                ax = float(decoded.get("accel_x", 0.0))
                                ay = float(decoded.get("accel_y", 0.0))
                                az = float(decoded.get("accel_z", 0.0))
                                if math.isfinite(ax) and math.isfinite(ay) and math.isfinite(az):
                                    mag = math.hypot(ax, ay, az)
                                    if math.isfinite(mag) and mag <= _MAX_VALID_ACCEL_MPS2:
                                        if peak_accel is None or mag > peak_accel:
                                            peak_accel = mag
                    p += nl_size + nlen
    except (OSError, ValueError, struct.error, IndexError, OverflowError):
        return SeiTelemetrySummary(total_frames=total_frames, corrupt_sei_frames=corrupt_sei_frames)

    if sei_count == 0:
        return SeiTelemetrySummary(
            has_sei=False,
            sei_frame_count=0,
            total_frames=total_frames,
            corrupt_sei_frames=corrupt_sei_frames,
        )

    return SeiTelemetrySummary(
        has_sei=True,
        sei_frame_count=sei_count,
        total_frames=total_frames,
        version=version,
        gear_states=sorted(gears),
        autopilot_states=sorted(ap_states),
        max_speed_mps=round(max_speed_mps, 3) if max_speed_mps is not None else None,
        max_speed_mph=round(max_speed_mps * 2.23693629, 2) if max_speed_mps is not None else None,
        min_steering_deg=round(min_steer, 2) if min_steer is not None else None,
        max_steering_deg=round(max_steer, 2) if max_steer is not None else None,
        brake_applied_frames=brake_frames,
        blinker_left_frames=left_blinker,
        blinker_right_frames=right_blinker,
        first_lat=first_lat,
        first_lon=first_lon,
        last_lat=last_lat,
        last_lon=last_lon,
        heading_deg=last_heading,
        peak_accel_mps2=round(peak_accel, 3) if peak_accel is not None else None,
        corrupt_sei_frames=corrupt_sei_frames,
    )


def select_gop_sample_range(
    seg: ParsedMP4Segment,
    start_seconds: float = 0.0,
    end_seconds: float | None = None,
    *,
    snap_nearest_start: bool = False,
    snap_nearest_end: bool = False,
) -> tuple[int, int]:
    """Select `[s_start, s_end)` sample indices starting on a sync keyframe (`stss`).

    - When `snap_nearest_start=False` (primary camera): picks the latest sync keyframe
      with `dts_sec <= start_seconds` (so the slice covers `[start_seconds, end_seconds]`).
    - When `snap_nearest_start=True` (secondary camera synced to primary's keyframe):
      picks the sync keyframe closest in timestamp to `start_seconds` (`< 5 ms` drift
      across all 6 Model Y HW4 cameras).
    """
    n = seg.sample_count
    ts = float(seg.media_timescale)
    clamped_start = max(0.0, start_seconds)
    target_end = seg.duration_seconds if end_seconds is None else max(clamped_start, end_seconds)

    syncs = seg.sync_sample_indices
    if snap_nearest_start:
        s_start = min(syncs, key=lambda idx: abs((seg.dts_ticks[idx] / ts) - clamped_start))
    else:
        s_start = syncs[0]
        for idx in syncs:
            if (seg.dts_ticks[idx] / ts) <= clamped_start + 1e-6:
                s_start = idx
            else:
                break

    if end_seconds is None or target_end >= seg.duration_seconds - 1e-6:
        s_end = n
    elif snap_nearest_end:
        best_end = s_start + 1
        best_diff = abs((seg.dts_ticks[best_end] / ts) - target_end)
        for cand in range(s_start + 1, n + 1):
            diff = abs((seg.dts_ticks[cand] / ts) - target_end)
            if diff <= best_diff:
                best_diff = diff
                best_end = cand
            elif (seg.dts_ticks[cand] / ts) > target_end + 0.5:
                break
        s_end = best_end
    else:
        s_end = n
        for cand in range(s_start + 1, n + 1):
            if (seg.dts_ticks[cand] / ts) >= target_end - 1e-6:
                s_end = cand
                break

    if s_end <= s_start:
        s_end = min(n, s_start + 1)
    return s_start, s_end


def _rle_unsigned(values: list[int]) -> list[tuple[int, int]]:
    if not values:
        return []
    out: list[tuple[int, int]] = []
    cur = values[0]
    cnt = 1
    for v in values[1:]:
        if v == cur:
            cnt += 1
        else:
            out.append((cnt, cur))
            cur = v
            cnt = 1
    out.append((cnt, cur))
    return out


def _patch_mvhd(mvhd_box: bytes, movie_duration: int, creation_1904: int) -> bytes:
    buf = bytearray(mvhd_box)
    ver = buf[8]
    if ver == 0:
        c32 = min(max(0, creation_1904), 0xFFFFFFFF)
        d32 = min(max(0, movie_duration), 0xFFFFFFFF)
        struct.pack_into(">II", buf, 12, c32, c32)
        struct.pack_into(">I", buf, 24, d32)
    elif ver == 1:
        struct.pack_into(">QQ", buf, 12, max(0, creation_1904), max(0, creation_1904))
        struct.pack_into(">Q", buf, 32, max(0, movie_duration))
    return bytes(buf)


def _patch_tkhd(tkhd_box: bytes, movie_duration: int, creation_1904: int) -> bytes:
    buf = bytearray(tkhd_box)
    ver = buf[8]
    if ver == 0:
        c32 = min(max(0, creation_1904), 0xFFFFFFFF)
        d32 = min(max(0, movie_duration), 0xFFFFFFFF)
        struct.pack_into(">II", buf, 12, c32, c32)
        struct.pack_into(">I", buf, 28, d32)
    elif ver == 1:
        struct.pack_into(">QQ", buf, 12, max(0, creation_1904), max(0, creation_1904))
        struct.pack_into(">Q", buf, 36, max(0, movie_duration))
    return bytes(buf)


def _patch_mdhd(mdhd_box: bytes, media_duration: int, creation_1904: int) -> bytes:
    buf = bytearray(mdhd_box)
    ver = buf[8]
    if ver == 0:
        c32 = min(max(0, creation_1904), 0xFFFFFFFF)
        d32 = min(max(0, media_duration), 0xFFFFFFFF)
        struct.pack_into(">II", buf, 12, c32, c32)
        struct.pack_into(">I", buf, 24, d32)
    elif ver == 1:
        struct.pack_into(">QQ", buf, 12, max(0, creation_1904), max(0, creation_1904))
        struct.pack_into(">Q", buf, 32, max(0, media_duration))
    return bytes(buf)


def _build_edts_box(movie_duration: int, media_time: int) -> bytes:
    if 0 <= movie_duration < 2**32 and -(2**31) <= media_time < 2**31:
        elst_payload = struct.pack(">IIIiHH", 0, 1, movie_duration, media_time, 1, 0)
    else:
        elst_payload = struct.pack(
            ">IIQqHH", 0x01000000, 1, max(0, movie_duration), media_time, 1, 0
        )
    return _make_box(b"edts", _make_box(b"elst", elst_payload))


def _select_richest_udta(segments: list[ParsedMP4Segment], attr: str) -> list[bytes]:
    best: list[bytes] = []
    best_score = (-1, -1)
    for seg in segments:
        boxes: list[bytes] = getattr(seg, attr)
        tags = extract_udta_tags_from_boxes(boxes)
        score = (len(tags), sum(len(b) for b in boxes))
        if score >= best_score:
            best_score = score
            best = boxes
    return best


def slice_and_concat_mp4(
    plans: list[tuple[ParsedMP4Segment, int, int]],
    dst_path: Path,
) -> SliceResult:
    """Losslessly slice and concatenate 1..N consecutive MP4 segment ranges into a `+faststart` MP4.

    Streams `mdat` directly from source files in 1 MiB chunks into a hidden `.part` file,
    computes SHA-256 on the fly, `fsync()`s, and atomically replaces `dst_path`.
    """
    if not plans:
        raise MP4FormatError("slice_and_concat_mp4 requires at least one segment plan")

    first_seg, first_start, _ = plans[0]
    base_timescale = first_seg.media_timescale
    movie_timescale = first_seg.movie_timescale

    all_deltas: list[int] = []
    all_sizes: list[int] = []
    all_syncs_1based: list[int] = []
    any_ctts = any(seg.ctts_offsets is not None for seg, _, _ in plans)
    all_ctts: list[int] = []
    stsd_entries: list[bytes] = [first_seg.stsd_entry]
    chunk_specs: list[tuple[int, int]] = []  # (samples_in_chunk, sample_description_index)
    copy_spans: list[tuple[Path, int, int]] = []  # coalesced (src_path, file_offset, length)

    total_samples = 0
    total_mdat_payload = 0

    for seg, s_start, s_end in plans:
        if s_start < 0 or s_end > seg.sample_count or s_start >= s_end:
            raise MP4FormatError(
                f"Invalid sample range [{s_start}, {s_end}) for {seg.path} (count={seg.sample_count})"
            )
        if seg.codec != first_seg.codec or seg.width != first_seg.width or seg.height != first_seg.height:
            raise MP4FormatError(
                f"Incompatible segment {seg.path.name} ({seg.codec} {seg.width}x{seg.height}) "
                f"vs {first_seg.path.name} ({first_seg.codec} {first_seg.width}x{first_seg.height})"
            )
        sync_set = set(seg.sync_sample_indices)
        if s_start not in sync_set:
            raise MP4FormatError(
                f"Slice start sample {s_start} in {seg.path.name} is not a sync keyframe"
            )

        # Match or append sample description entry in stsd
        if seg.avcc_box is not None and seg.avcc_box == first_seg.avcc_box:
            sdi = 1
        elif seg.stsd_entry == first_seg.stsd_entry:
            sdi = 1
        else:
            stsd_entries.append(seg.stsd_entry)
            sdi = len(stsd_entries)

        seg_count = s_end - s_start
        chunk_specs.append((seg_count, sdi))

        # Scale deltas if media_timescale ever differs across segments
        if seg.media_timescale == base_timescale:
            all_deltas.extend(seg.sample_deltas[s_start:s_end])
        else:
            ratio = base_timescale / float(seg.media_timescale)
            all_deltas.extend(
                max(1, int(round(d * ratio))) for d in seg.sample_deltas[s_start:s_end]
            )

        for local_idx in seg.sync_sample_indices:
            if s_start <= local_idx < s_end:
                all_syncs_1based.append(total_samples + (local_idx - s_start) + 1)

        if any_ctts:
            if seg.ctts_offsets is not None:
                if seg.media_timescale == base_timescale:
                    all_ctts.extend(seg.ctts_offsets[s_start:s_end])
                else:
                    ratio = base_timescale / float(seg.media_timescale)
                    all_ctts.extend(
                        int(round(c * ratio)) for c in seg.ctts_offsets[s_start:s_end]
                    )
            else:
                all_ctts.extend([0] * seg_count)

        for off, sz in seg.samples[s_start:s_end]:
            all_sizes.append(sz)
            total_mdat_payload += sz
            if (
                copy_spans
                and copy_spans[-1][0] == seg.path
                and copy_spans[-1][1] + copy_spans[-1][2] == off
            ):
                prev_p, prev_off, prev_len = copy_spans[-1]
                copy_spans[-1] = (prev_p, prev_off, prev_len + sz)
            else:
                copy_spans.append((seg.path, off, sz))

        total_samples += seg_count

    media_duration = sum(all_deltas)
    movie_duration = int(round(media_duration * (movie_timescale / float(base_timescale))))
    start_offset_sec = first_seg.dts_ticks[first_start] / float(first_seg.media_timescale)
    new_creation_1904 = first_seg.creation_time_1904 + int(round(start_offset_sec))

    # Build stsd
    stsd_payload = struct.pack(">II", 0, len(stsd_entries)) + b"".join(stsd_entries)
    stsd_out = _make_box(b"stsd", stsd_payload)

    # Build stts
    rle_stts = _rle_unsigned(all_deltas)
    stts_payload = bytearray(struct.pack(">II", 0, len(rle_stts)))
    for cnt, delta in rle_stts:
        stts_payload.extend(struct.pack(">II", cnt, delta))
    stts_out = _make_box(b"stts", bytes(stts_payload))

    # Build stss
    stss_payload = struct.pack(
        f">II{len(all_syncs_1based)}I", 0, len(all_syncs_1based), *all_syncs_1based
    )
    stss_out = _make_box(b"stss", stss_payload)

    # Build optional ctts
    ctts_out = b""
    if any_ctts:
        rle_ctts = _rle_unsigned(all_ctts)
        neg_ctts = any(c < 0 for _, c in rle_ctts)
        ver_flags = 0x01000000 if neg_ctts else 0
        ctts_payload = bytearray(struct.pack(">II", ver_flags, len(rle_ctts)))
        fmt = ">Ii" if neg_ctts else ">II"
        for cnt, coff in rle_ctts:
            ctts_payload.extend(struct.pack(fmt, cnt, coff))
        ctts_out = _make_box(b"ctts", bytes(ctts_payload))

    # Coalesce chunks when all segments share sample_description_index == 1
    if all(sdi == 1 for _, sdi in chunk_specs):
        final_chunks = [(total_samples, 1)]
    else:
        final_chunks = chunk_specs

    stsc_payload = bytearray(struct.pack(">II", 0, len(final_chunks)))
    for idx, (spc, sdi) in enumerate(final_chunks, start=1):
        stsc_payload.extend(struct.pack(">III", idx, spc, sdi))
    stsc_out = _make_box(b"stsc", bytes(stsc_payload))

    stsz_payload = struct.pack(f">III{total_samples}I", 0, 0, total_samples, *all_sizes)
    stsz_out = _make_box(b"stsz", stsz_payload)

    # Determine whether 64-bit chunk offsets (`co64`) or 64-bit `mdat` header are needed
    use_64bit_mdat = (8 + total_mdat_payload) >= 2**32
    mdat_hdr_size = 16 if use_64bit_mdat else 8
    use_co64 = (len(first_seg.ftyp_box) + 16 * 1024 * 1024 + total_mdat_payload) >= 2**32

    segments_only = [seg for seg, _, _ in plans]
    trak_udtas = _select_richest_udta(segments_only, "trak_udta_boxes")
    moov_udtas = _select_richest_udta(segments_only, "moov_udta_boxes")

    def _assemble_moov(first_chunk_data_offset: int) -> bytes:
        chunk_offsets: list[int] = []
        cur_data_off = first_chunk_data_offset
        size_cursor = 0
        for spc, _ in final_chunks:
            chunk_offsets.append(cur_data_off)
            cur_data_off += sum(all_sizes[size_cursor : size_cursor + spc])
            size_cursor += spc

        if use_co64:
            co_payload = struct.pack(
                f">II{len(chunk_offsets)}Q", 0, len(chunk_offsets), *chunk_offsets
            )
            co_box = _make_box(b"co64", co_payload)
        else:
            co_payload = struct.pack(
                f">II{len(chunk_offsets)}I", 0, len(chunk_offsets), *chunk_offsets
            )
            co_box = _make_box(b"stco", co_payload)

        stbl_out = _make_box(
            b"stbl",
            stsd_out + stts_out + stss_out + ctts_out + stsc_out + stsz_out + co_box,
        )
        minf_out = _make_box(b"minf", first_seg.vmhd_box + first_seg.dinf_box + stbl_out)
        mdhd_out = _patch_mdhd(first_seg.mdhd_box, media_duration, new_creation_1904)
        mdia_out = _make_box(b"mdia", mdhd_out + first_seg.hdlr_box + minf_out)

        tkhd_out = _patch_tkhd(first_seg.tkhd_box, movie_duration, new_creation_1904)
        edts_out = (
            _build_edts_box(movie_duration, all_ctts[0] if any_ctts and all_ctts else 0)
            if (first_seg.has_edts or any_ctts)
            else b""
        )
        trak_out = _make_box(b"trak", tkhd_out + edts_out + mdia_out + b"".join(trak_udtas))
        mvhd_out = _patch_mvhd(first_seg.mvhd_box, movie_duration, new_creation_1904)
        return _make_box(b"moov", mvhd_out + trak_out + b"".join(moov_udtas))

    placeholder_moov = _assemble_moov(0)
    mdat_offset = len(first_seg.ftyp_box) + len(placeholder_moov)
    mdat_data_offset = mdat_offset + mdat_hdr_size
    final_moov = _assemble_moov(mdat_data_offset)
    if len(final_moov) != len(placeholder_moov):
        raise MP4FormatError("Internal moov size invariant violated during stco patching")

    if use_64bit_mdat:
        mdat_header = struct.pack(">I4sQ", 1, b"mdat", 16 + total_mdat_payload)
    else:
        mdat_header = struct.pack(">I4s", 8 + total_mdat_payload, b"mdat")

    dst = Path(dst_path)
    dst.parent.mkdir(parents=True, exist_ok=True)
    part_path = dst.with_name(
        f".{dst.name}.part.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    hasher = hashlib.sha256()
    bytes_written = 0

    try:
        with part_path.open("wb") as out_fh:
            for header_chunk in (first_seg.ftyp_box, final_moov, mdat_header):
                out_fh.write(header_chunk)
                hasher.update(header_chunk)
                bytes_written += len(header_chunk)

            for src_file, span_off, span_len in copy_spans:
                remaining = span_len
                with src_file.open("rb") as in_fh:
                    in_fh.seek(span_off)
                    while remaining > 0:
                        chunk = in_fh.read(min(_STREAM_COPY_CHUNK, remaining))
                        if not chunk:
                            raise MP4FormatError(
                                f"Unexpected EOF copying media span from {src_file} at {span_off}"
                            )
                        out_fh.write(chunk)
                        hasher.update(chunk)
                        bytes_written += len(chunk)
                        remaining -= len(chunk)

            out_fh.flush()
            os.fsync(out_fh.fileno())

        os.replace(part_path, dst)
        fsync_directory(dst.parent)
    except Exception:
        part_path.unlink(missing_ok=True)
        raise

    duration_sec = round(media_duration / float(base_timescale), 6)
    last_seg, _, last_end = plans[-1]
    if len(plans) == 1:
        actual_end_sec = last_seg.dts_ticks[last_end] / float(last_seg.media_timescale)
    else:
        actual_end_sec = start_offset_sec + duration_sec

    fps_val = round(total_samples / duration_sec, 4) if duration_sec > 0 else 0.0
    udta_tags = extract_udta_tags_from_boxes([*trak_udtas, *moov_udtas])
    sei_summary = extract_sei_telemetry(dst)

    return SliceResult(
        output_path=dst,
        size_bytes=bytes_written,
        sha256=hasher.hexdigest(),
        duration_seconds=duration_sec,
        actual_start_seconds=round(start_offset_sec, 6),
        actual_end_seconds=round(actual_end_sec, 6),
        width=first_seg.width,
        height=first_seg.height,
        codec=first_seg.codec,
        fps=fps_val,
        nb_frames=total_samples,
        udta_tags=udta_tags,
        sei_summary=sei_summary,
    )


def slice_mp4_gop(
    src_path: Path,
    dst_path: Path,
    start_seconds: float = 0.0,
    end_seconds: float | None = None,
    *,
    snap_nearest_start: bool = False,
    snap_nearest_end: bool = False,
) -> SliceResult:
    """Losslessly slice a single MP4 file to `[start_seconds, end_seconds]` at GOP boundaries."""
    seg = parse_mp4_segment(src_path)
    if seg.num_tracks > 1:
        raise MP4FormatError(
            f"MP4 {src_path} has {seg.num_tracks} tracks; multi-track audio+video trimming requires ffmpeg stream copy"
        )
    s_start, s_end = select_gop_sample_range(
        seg,
        start_seconds=start_seconds,
        end_seconds=end_seconds,
        snap_nearest_start=snap_nearest_start,
        snap_nearest_end=snap_nearest_end,
    )
    return slice_and_concat_mp4([(seg, s_start, s_end)], dst_path)


def relocate_moov_to_faststart(src_path: Path, dst_path: Path) -> SliceResult:
    """Losslessly rewrite a single-video-track MP4 into `+faststart` (`ftyp | moov | mdat`) layout."""
    seg = parse_mp4_segment(src_path)
    if seg.num_tracks > 1:
        raise MP4FormatError(
            f"MP4 {src_path} has {seg.num_tracks} tracks; multi-track relocation requires ffmpeg"
        )
    return slice_and_concat_mp4([(seg, 0, seg.sample_count)], dst_path)
