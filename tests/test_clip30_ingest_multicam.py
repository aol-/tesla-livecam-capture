from __future__ import annotations

import contextlib
import hashlib
import http.client
import io
import json
import os
import struct
import subprocess
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import patch

from tesla_livecam.cli import main as cli_main
from tesla_livecam.clip30 import (
    detect_default_gateway_ip,
    discover_usb_sources,
    run_clip30_pass,
    watch_clip30_loop,
)
from tesla_livecam.config import load_config, render_default_config
from tesla_livecam.errors import MP4FormatError
from tesla_livecam.mp4_slice import (
    extract_mp4_udta_tags,
    extract_sei_telemetry,
    is_faststart_mp4,
    is_mp4_ready,
    parse_mp4_segment,
    relocate_moov_to_faststart,
    select_gop_sample_range,
    slice_and_concat_mp4,
    slice_mp4_gop,
    wait_for_mp4_ready,
)
from tesla_livecam.pipeline import LivecamPipeline
from tesla_livecam.server import LivecamHTTPServer

REPO_ROOT = Path(__file__).resolve().parents[1]


def _discover_local_reference_dirs() -> tuple[Path | None, Path | None]:
    env_dir = os.environ.get("TESLA_LIVECAM_REF_VIDEOS_DIR", "").strip()
    roots: list[Path] = []
    if env_dir:
        roots.append(Path(env_dir).expanduser())
    scratch_root = Path.home() / ".gemini" / "antigravity" / "scratch"
    if scratch_root.is_dir():
        for cand in sorted(scratch_root.glob("*/Videos")):
            roots.append(cand)
    for root in roots:
        if not root.is_dir():
            continue
        sentry_matches = sorted(root.glob("02_Full_Sentry_Folder_*"))
        recent_matches = sorted(root.glob("03_Post_Incident_RecentClips_*"))
        if sentry_matches and recent_matches:
            return sentry_matches[0], recent_matches[0]
    return None, None


REF_SENTRY_DIR, REF_RECENT_DIR = _discover_local_reference_dirs()


def _box(btype: bytes, payload: bytes) -> bytes:
    return struct.pack(">I4s", 8 + len(payload), btype) + payload


def _encode_varint(val: int) -> bytes:
    out = bytearray()
    v = int(val)
    while True:
        b = v & 0x7F
        v >>= 7
        if v:
            out.append(b | 0x80)
        else:
            out.append(b)
            break
    return bytes(out)


def _escape_rbsp(rbsp: bytes) -> bytes:
    """Insert H.264 0x03 emulation-prevention byte after 0x00 0x00 before 0x00..0x03."""
    out = bytearray([rbsp[0]])
    zeros = 0
    for b in rbsp[1:]:
        if zeros == 2 and b in (0, 1, 2, 3):
            out.append(3)
            zeros = 0
        out.append(b)
        if b == 0:
            zeros += 1
        else:
            zeros = 0
    return bytes(out)


def _build_tesla_sei_nal(frame_seq: int, speed_mps: float = 12.5, gear: int = 1) -> bytes:
    """Build a genuine H.264 `nal_unit_type=6` SEI NAL with Tesla `0x42424269` + Protobuf + RBSP escaping."""
    pb = bytearray()
    pb.extend(_encode_varint((1 << 3) | 0) + _encode_varint(1))  # version = 1
    pb.extend(_encode_varint((2 << 3) | 0) + _encode_varint(gear))  # gear_state
    pb.extend(_encode_varint((3 << 3) | 0) + _encode_varint(frame_seq))  # frame_seq_no
    pb.extend(_encode_varint((4 << 3) | 5) + struct.pack("<f", speed_mps))  # speed
    pb.extend(_encode_varint((6 << 3) | 5) + struct.pack("<f", -3.5))  # steering
    pb.extend(_encode_varint((9 << 3) | 0) + _encode_varint(1))  # brake_applied
    pb.extend(_encode_varint((10 << 3) | 0) + _encode_varint(1))  # SELF_DRIVING
    pb.extend(_encode_varint((11 << 3) | 1) + struct.pack("<d", 37.3947))  # lat
    pb.extend(_encode_varint((12 << 3) | 1) + struct.pack("<d", -122.1503))  # lon
    # Include 0x00 0x00 0x00 bytes inside double payload to exercise RBSP 00 00 03 unescaping!
    pb.extend(_encode_varint((14 << 3) | 1) + b"\x00\x00\x00\x00\x00\x00\xf0\x3f")  # accel_x = 1.0

    sei_payload = b"\x42\x42\x42\x69" + bytes(pb)
    rbsp = bytes([0x06, 0x05, len(sei_payload)]) + sei_payload + b"\x80"
    return _escape_rbsp(rbsp)


def _create_synthetic_tesla_raw_mp4(
    dst_path: Path,
    *,
    width: int = 320,
    height: int = 240,
    duration_sec: int = 4,
    fps: int = 10,
    city: str = "Palo Alto",
    street: str = "Deer Creek Rd",
    inject_sei: bool = True,
) -> Path:
    """Generate a playable H.264 MP4 and rewrite it into Tesla's trailing-`moov` layout
    (`ftyp | free | mdat | moov`) with `has_b_frames=0`, `trak/udta` city/street tags, and `0x424242` SEI NALs!
    """
    dst_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_src = dst_path.with_name(f".gen_{dst_path.name}")
    try:
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                f"testsrc2=size={width}x{height}:rate={fps}",
                "-t",
                str(duration_sec),
                "-g",
                str(fps),
                "-bf",
                "0",
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                str(tmp_src),
            ],
            check=True,
        )
        seg = parse_mp4_segment(tmp_src)

        # Inject 0x424242 SEI NAL before every sample's VCL NAL and place moov AFTER mdat!
        new_samples: list[bytes] = []
        with tmp_src.open("rb") as fh:
            for idx, (off, sz) in enumerate(seg.samples):
                fh.seek(off)
                raw_sample = fh.read(sz)
                if inject_sei:
                    sei_nal = _build_tesla_sei_nal(1000 + idx, speed_mps=15.0)
                    raw_sample = struct.pack(">I", len(sei_nal)) + sei_nal + raw_sample
                new_samples.append(raw_sample)

        mdat_payload = b"".join(new_samples)
        free_box = _box(b"free", b"")
        mdat_box = _box(b"mdat", mdat_payload)
        mdat_data_offset = len(seg.ftyp_box) + len(free_box) + 8

        total_samples = len(new_samples)
        sizes = [len(s) for s in new_samples]
        stsd_out = seg.stsd_box
        rle_stts = [(total_samples, seg.sample_deltas[0])]
        stts_out = _box(b"stts", struct.pack(">IIII", 0, 1, rle_stts[0][0], rle_stts[0][1]))
        syncs_1b = [i + 1 for i in seg.sync_sample_indices]
        stss_out = _box(b"stss", struct.pack(f">II{len(syncs_1b)}I", 0, len(syncs_1b), *syncs_1b))
        stsc_out = _box(b"stsc", struct.pack(">IIIII", 0, 1, 1, total_samples, 1))
        stsz_out = _box(b"stsz", struct.pack(f">III{total_samples}I", 0, 0, total_samples, *sizes))
        stco_out = _box(b"stco", struct.pack(">III", 0, 1, mdat_data_offset))
        stbl_out = _box(b"stbl", stsd_out + stts_out + stss_out + stsc_out + stsz_out + stco_out)
        minf_out = _box(b"minf", seg.vmhd_box + seg.dinf_box + stbl_out)
        mdia_out = _box(b"mdia", seg.mdhd_box + seg.hdlr_box + minf_out)

        # Build Tesla-style trak/udta with \xa9cmt (street) and \xa9nam (city)
        ilst_items = b""
        if street:
            data_b = _box(b"data", struct.pack(">II", 1, 0) + street.encode("utf-8"))
            ilst_items += _box(b"\xa9cmt", data_b)
        if city:
            data_b = _box(b"data", struct.pack(">II", 1, 0) + city.encode("utf-8"))
            ilst_items += _box(b"\xa9nam", data_b)
        hdlr_meta = _box(b"hdlr", b"\x00\x00\x00\x00mhlrmdir" + b"\x00" * 13)
        meta_box = _box(b"meta", b"\x00\x00\x00\x00" + hdlr_meta + _box(b"ilst", ilst_items))
        trak_udta = _box(b"udta", meta_box)

        edts_out = _box(b"edts", _box(b"elst", struct.pack(">IIIiHH", 0, 1, seg.movie_duration, 0, 1, 0)))
        trak_out = _box(b"trak", seg.tkhd_box + edts_out + mdia_out + trak_udta)
        moov_out = _box(b"moov", seg.mvhd_box + trak_out)

        dst_path.parent.mkdir(parents=True, exist_ok=True)
        dst_path.write_bytes(seg.ftyp_box + free_box + mdat_box + moov_out)
        return dst_path
    finally:
        tmp_src.unlink(missing_ok=True)


def _run_cli(args: list[str], env: dict[str, str]) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with patch.dict(os.environ, env, clear=True):
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli_main(args)
    return rc, out.getvalue(), err.getvalue()


def _http_json(
    url: str,
    method: str = "GET",
    body: bytes | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict]:
    req_headers = dict(headers or {})
    if body is not None and "Content-Type" not in req_headers:
        req_headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, method=method, headers=req_headers)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        try:
            raw = exc.read().decode("utf-8")
            return exc.code, json.loads(raw) if raw else {}
        finally:
            exc.close()


class TestMP4SliceAndSei(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_trailing_moov_gop_slice_concat_faststart_udta_and_sei(self) -> None:
        seg1_path = _create_synthetic_tesla_raw_mp4(
            self.tmp_dir / "2026-12-16_16-03-05-front.mp4",
            duration_sec=4,
            fps=10,
            city="Mountain View",
            street="Deer Creek Rd",
            inject_sei=True,
        )
        seg2_path = _create_synthetic_tesla_raw_mp4(
            self.tmp_dir / "2026-12-16_16-04-05-front.mp4",
            duration_sec=4,
            fps=10,
            city="Palo Alto",
            street="",
            inject_sei=True,
        )

        # Raw trailing-moov segments are NOT faststart yet, but ARE flush-ready
        self.assertFalse(is_faststart_mp4(seg1_path))
        self.assertTrue(is_mp4_ready(seg1_path))
        self.assertTrue(wait_for_mp4_ready(seg1_path, settle_seconds=0.05, timeout_seconds=1.0))

        s1 = parse_mp4_segment(seg1_path)
        s2 = parse_mp4_segment(seg2_path)
        a1, b1 = select_gop_sample_range(s1, start_seconds=2.0, end_seconds=None)
        a2, b2 = select_gop_sample_range(s2, start_seconds=0.0, end_seconds=2.0)

        stitched = self.tmp_dir / "stitched.mp4"
        res = slice_and_concat_mp4([(s1, a1, b1), (s2, a2, b2)], stitched)

        self.assertTrue(is_faststart_mp4(stitched))
        self.assertAlmostEqual(res.duration_seconds, 4.0, places=1)
        self.assertEqual(res.nb_frames, 40)
        # Richest udta preserved (seg1 had both city & street!)
        tags = extract_mp4_udta_tags(stitched)
        self.assertEqual(tags.get("city"), "Mountain View")
        self.assertEqual(tags.get("street"), "Deer Creek Rd")

        # All 40 frames keep their RBSP-unescaped 0x424242 SEI telemetry!
        sei = extract_sei_telemetry(stitched)
        self.assertTrue(sei.has_sei)
        self.assertEqual(sei.sei_frame_count, 40)
        self.assertEqual(sei.gear_states, ["DRIVE"])
        self.assertEqual(sei.autopilot_states, ["SELF_DRIVING"])
        self.assertAlmostEqual(sei.max_speed_mps or 0.0, 15.0, places=2)
        self.assertAlmostEqual(sei.first_lat or 0.0, 37.3947, places=3)
        self.assertAlmostEqual(sei.peak_accel_mps2 or 0.0, 1.0, places=2)

        # Full H.264 decode verification via ffmpeg
        proc = subprocess.run(
            ["ffmpeg", "-v", "error", "-i", str(stitched), "-fps_mode", "passthrough", "-f", "null", "-"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertEqual(proc.stderr.strip(), "")

    def test_error_paths_corrupt_incompatible_and_bframe_ctts(self) -> None:
        empty = self.tmp_dir / "empty.mp4"
        empty.write_bytes(b"")
        self.assertFalse(is_mp4_ready(empty))
        self.assertFalse(wait_for_mp4_ready(empty, settle_seconds=0.02, timeout_seconds=0.06))
        with self.assertRaises(MP4FormatError):
            parse_mp4_segment(empty)

        truncated = self.tmp_dir / "trunc.mp4"
        truncated.write_bytes(b"\x00\x00\x00\x20ftypmp42\x00\x00")
        self.assertFalse(is_mp4_ready(truncated))
        with self.assertRaises(MP4FormatError):
            parse_mp4_segment(truncated)

        # Incompatible dimensions across 2 segments must fail cleanly without leaving .part files
        p_big = _create_synthetic_tesla_raw_mp4(self.tmp_dir / "big.mp4", width=320, height=240, duration_sec=2)
        p_small = _create_synthetic_tesla_raw_mp4(self.tmp_dir / "small.mp4", width=160, height=120, duration_sec=2)
        s_big = parse_mp4_segment(p_big)
        s_small = parse_mp4_segment(p_small)
        bad_dst = self.tmp_dir / "bad_out.mp4"
        with self.assertRaises(MP4FormatError):
            slice_and_concat_mp4([(s_big, 0, 10), (s_small, 0, 10)], bad_dst)
        self.assertFalse(bad_dst.exists())

        # Non-sync start sample must raise MP4FormatError
        with self.assertRaises(MP4FormatError):
            slice_and_concat_mp4([(s_big, 1, 10)], bad_dst)

        # B-frame (`ctts`) MP4 slice verification
        bframe_mp4 = self.tmp_dir / "bframe.mp4"
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=size=320x240:rate=10",
                "-t",
                "4",
                "-g",
                "10",
                "-bf",
                "2",
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                str(bframe_mp4),
            ],
            check=True,
        )
        b_out = self.tmp_dir / "bframe_sliced.mp4"
        b_res = slice_mp4_gop(bframe_mp4, b_out, start_seconds=1.1, end_seconds=3.0)
        self.assertTrue(is_faststart_mp4(b_out))
        self.assertEqual(b_res.nb_frames, 20)
        reloc_out = self.tmp_dir / "relocated.mp4"
        relocate_moov_to_faststart(p_big, reloc_out)
        self.assertTrue(is_faststart_mp4(reloc_out))


@unittest.skipUnless(
    REF_SENTRY_DIR is not None
    and REF_RECENT_DIR is not None
    and REF_SENTRY_DIR.is_dir()
    and REF_RECENT_DIR.is_dir(),
    "Read-only 2026 Model Y reference videos not present on disk",
)
class TestReal2026ModelYReferenceClips(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_real_sentry_event_trigger_anchor_seam_stitch_and_driving_sei(self) -> None:
        assert REF_SENTRY_DIR is not None
        # Snapshot directory entry count & event.json mtime to verify 100% read-only access
        before_entries = {p.name: (p.stat().st_size, p.stat().st_mtime_ns) for p in REF_SENTRY_DIR.iterdir()}
        expected_sentry_tags = extract_mp4_udta_tags(
            sorted(REF_SENTRY_DIR.glob("*-front.mp4"))[-1]
        )

        out_dir = self.tmp_dir / "outbox"
        state_dir = self.tmp_dir / "state"

        # 1) Default 30s + 5s post-pad extraction anchored on event.json timestamp
        summary = run_clip30_pass(
            REF_SENTRY_DIR,
            out_dir=out_dir,
            state_dir=state_dir,
            duration_seconds=30.0,
            post_pad_seconds=5.0,
        )
        self.assertEqual(summary.extracted, 1)
        self.assertEqual(summary.errors, [])
        bundle = summary.bundles[0]
        self.assertEqual(bundle.anchor_mode, "event_timestamp")
        self.assertEqual(bundle.camera_count, 6)
        self.assertEqual(
            [c.camera for c in bundle.clips],
            ["front", "back", "left_repeater", "right_repeater", "left_pillar", "right_pillar"],
        )
        self.assertTrue(Path(bundle.event_json_path).is_file())

        # All 6 cameras share identical ExportDash prefix, +faststart, preserved udta, and <50ms sync!
        durations = [c.duration_seconds for c in bundle.clips]
        self.assertLess(max(durations) - min(durations), 0.05)
        for clip in bundle.clips:
            clip_path = Path(clip.output_path)
            self.assertTrue(clip.filename.startswith(f"{bundle.clip_timestamp_prefix}-"))
            self.assertTrue(is_faststart_mp4(clip_path))
            self.assertEqual(clip.udta_tags.get("city"), expected_sentry_tags.get("city"))
            self.assertTrue(bool(clip.udta_tags.get("city")))

        # Verify ffprobe on front 2896x1876 clip
        front_clip = Path(bundle.clips[0].output_path)
        probe_raw = subprocess.check_output(
            ["ffprobe", "-v", "error", "-show_format", "-show_streams", "-of", "json", str(front_clip)],
            text=True,
        )
        probe = json.loads(probe_raw)
        self.assertEqual(int(probe["streams"][0]["width"]), 2896)
        self.assertEqual(int(probe["streams"][0]["height"]), 1876)
        self.assertEqual(probe["streams"][0]["tags"].get("title"), expected_sentry_tags.get("title"))

        # 2) Seam-crossing 45s extraction across preceding + final segments (front + back)
        seam_out = self.tmp_dir / "outbox_seam"
        seam_state = self.tmp_dir / "state_seam"
        seam_summary = run_clip30_pass(
            REF_SENTRY_DIR,
            out_dir=seam_out,
            state_dir=seam_state,
            duration_seconds=45.0,
            post_pad_seconds=5.0,
            cameras_filter={"front", "back"},
        )
        self.assertEqual(seam_summary.extracted, 1)
        seam_bundle = seam_summary.bundles[0]
        self.assertEqual(len(seam_bundle.clips[0].source_segments), 2)
        self.assertGreaterEqual(seam_bundle.duration_seconds, 44.5)
        self.assertTrue(is_faststart_mp4(Path(seam_bundle.clips[0].output_path)))

        # 3) Driving SEI + street udta seam stitch across first two driving segments
        front_segments = sorted(REF_SENTRY_DIR.glob("*-front.mp4"))
        s_drv1 = parse_mp4_segment(front_segments[0])
        s_drv2 = parse_mp4_segment(front_segments[1])
        a1, b1 = select_gop_sample_range(s_drv1, start_seconds=50.0, end_seconds=None)
        a2, b2 = select_gop_sample_range(s_drv2, start_seconds=0.0, end_seconds=10.0)
        drv_out = self.tmp_dir / "driving_sei_stitch.mp4"
        drv_res = slice_and_concat_mp4([(s_drv1, a1, b1), (s_drv2, a2, b2)], drv_out)
        self.assertTrue(is_faststart_mp4(drv_out))
        self.assertEqual(drv_res.udta_tags.get("city"), s_drv1.udta_tags.get("city"))
        self.assertEqual(drv_res.udta_tags.get("street"), s_drv1.udta_tags.get("street"))
        self.assertTrue(bool(drv_res.udta_tags.get("street")))
        self.assertTrue(drv_res.sei_summary.has_sei)
        self.assertEqual(drv_res.sei_summary.sei_frame_count, drv_res.nb_frames)
        self.assertIn("DRIVE", drv_res.sei_summary.gear_states)
        self.assertGreater(drv_res.sei_summary.max_speed_mph or 0.0, 20.0)
        dec = subprocess.run(
            ["ffmpeg", "-v", "error", "-i", str(drv_out), "-fps_mode", "passthrough", "-f", "null", "-"],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(dec.returncode, 0, dec.stderr)

        # Verify read-only reference directory was completely untouched
        after_entries = {p.name: (p.stat().st_size, p.stat().st_mtime_ns) for p in REF_SENTRY_DIR.iterdir()}
        self.assertEqual(before_entries, after_entries)

    def test_real_recent_clips_tail_fallback_and_non_consecutive_gap_guard(self) -> None:
        assert REF_RECENT_DIR is not None
        out_dir = self.tmp_dir / "recent_out"
        state_dir = self.tmp_dir / "recent_state"
        # Request 90s on RecentClips where 16-13-51 (~50.3s) is separated by a 7-min parking gap from 16-05-49!
        summary = run_clip30_pass(
            REF_RECENT_DIR,
            out_dir=out_dir,
            state_dir=state_dir,
            duration_seconds=90.0,
        )
        self.assertEqual(summary.extracted, 1)
        b = summary.bundles[0]
        self.assertEqual(b.anchor_mode, "tail_fallback")
        self.assertEqual(b.camera_count, 6)
        # Must NOT stitch 16-05-49 across the 7-minute parking discontinuity!
        self.assertEqual(len(b.clips[0].source_segments), 1)
        self.assertLessEqual(b.duration_seconds, 51.0)


class TestClip30PushIngestAnd6CamWebStudio(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_env(self) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if not k.startswith("TESLA_LIVECAM_")}
        env["HOME"] = str(self.tmp_dir / "home")
        env["XDG_CONFIG_HOME"] = str(self.tmp_dir / "xdg")
        env["TESLA_LIVECAM_RECORDINGS_DIR"] = str(self.tmp_dir / "recordings")
        env["TESLA_LIVECAM_INBOX_DIR"] = str(self.tmp_dir / "inbox")
        env["TESLA_LIVECAM_STATE_DIR"] = str(self.tmp_dir / "state")
        env["TESLA_LIVECAM_LOCAL_DEST_DIR"] = str(self.tmp_dir / "dest")
        return env

    def _make_server_config(self, auth_token: str = "pixel-secret"):
        with patch.dict(os.environ, self._base_env(), clear=True):
            cfg = load_config()
        cfg.general.notify = False
        cfg.capture.resolution = "320x240"
        cfg.capture.fps = 10
        cfg.capture.duration_seconds = 1
        cfg.server.host = "127.0.0.1"
        cfg.server.port = 0
        cfg.server.auth_token = auth_token
        cfg.server.retry_interval_seconds = 0
        return cfg

    def test_proc_net_route_gateway_detection_and_date_partitioned_discovery(self) -> None:
        fake_route = self.tmp_dir / "route"
        # 127.0.0.1 in little-endian host u32 hex on x86_64/arm64 = 0100007F; 192.168.188.1 = 01BCA8C0
        gw_127_hex = f"{struct.unpack('=I', bytes([127, 0, 0, 1]))[0]:08X}"
        gw_hotspot_hex = f"{struct.unpack('=I', bytes([192, 168, 188, 1]))[0]:08X}"
        fake_route.write_text(
            "Iface\tDestination\tGateway\tFlags\tRefCnt\tUse\tMetric\tMask\n"
            f"eth0\t00000000\t{gw_127_hex}\t0003\t0\t0\t100\t00000000\n"
            f"wlan0\t00BCA8C0\t00000000\t0001\t0\t0\t600\t00FFFFFF\n"
            f"wlan0\t00000000\t{gw_hotspot_hex}\t0003\t0\t0\t600\t00000000\n",
            encoding="utf-8",
        )
        with patch.dict(os.environ, {"GATEWAY_IP": ""}, clear=False):
            self.assertEqual(detect_default_gateway_ip(fake_route, preferred_iface="wlan0"), "192.168.188.1")
            self.assertEqual(detect_default_gateway_ip(fake_route), "127.0.0.1")

        # Date-partitioned RecentClips/YYYY-MM-DD/*.mp4 discovery
        usb_root = self.tmp_dir / "usb" / "TeslaCam"
        dated_dir = usb_root / "RecentClips" / "2026-12-16"
        _create_synthetic_tesla_raw_mp4(dated_dir / "2026-12-16_12-00-00-front.mp4", duration_sec=2)
        sources = discover_usb_sources(self.tmp_dir / "usb", source_mode="auto")
        self.assertEqual(len(sources), 1)
        self.assertEqual(sources[0].kind, "recent")

    def test_end_to_end_clip30_gateway_push_ingest_dedupe_6cam_studio_and_lossless_trim(self) -> None:
        # Build a synthetic 6-camera SavedClips event on a simulated USB drive (> 64 KiB clip sizes or chunked test)
        usb_event = self.tmp_dir / "usb" / "TeslaCam" / "SavedClips" / "2026-12-16_18-30-00"
        cameras = ("front", "back", "left_repeater", "right_repeater", "left_pillar", "right_pillar")
        for cam in cameras:
            _create_synthetic_tesla_raw_mp4(
                usb_event / f"2026-12-16_18-29-30-{cam}.mp4",
                width=320 if cam == "front" else 160,
                height=240 if cam == "front" else 120,
                duration_sec=4,
                fps=10,
                city="Palo Alto",
                street="Page Mill Rd",
                inject_sei=True,
            )
        (usb_event / "event.json").write_text(
            json.dumps(
                {
                    "timestamp": "2026-12-16T18:29:32",
                    "city": "Palo Alto",
                    "street": "Page Mill Rd",
                    "est_lat": "37.3947",
                    "est_lon": "-122.1503",
                    "reason": "user_interaction_dashcam_icon_tapped",
                    "camera": "0",
                }
            ),
            encoding="utf-8",
        )

        outbox_dir = self.tmp_dir / "sbc_outbox"
        sbc_state = self.tmp_dir / "sbc_state"
        fake_route = self.tmp_dir / "proc_route"
        gw_127_hex = f"{struct.unpack('=I', bytes([127, 0, 0, 1]))[0]:08X}"
        fake_route.write_text(
            "Iface\tDestination\tGateway\tFlags\n"
            f"wlan0\t00000000\t{gw_127_hex}\t0003\n",
            encoding="utf-8",
        )

        # 1) Offline hotspot resilience: pushing to closed port extracts locally & marks push_pending=1
        res_offline = run_clip30_pass(
            self.tmp_dir / "usb",
            out_dir=outbox_dir,
            state_dir=sbc_state,
            duration_seconds=3.0,
            post_pad_seconds=1.0,
            push_url="http://{gateway_ip}:9/ingest/{event_id}/{filename}",
            push_token="pixel-secret",
            route_path=fake_route,
        )
        self.assertEqual(res_offline.extracted, 1)
        self.assertEqual(res_offline.push_pending, 1)
        extracted_front = Path(res_offline.bundles[0].clips[0].output_path)
        self.assertTrue(extracted_front.is_file())
        extracted_front_sha = hashlib.sha256(extracted_front.read_bytes()).hexdigest()

        # 2) Start workstation / phone HTTP ingest server and retry push -> succeeds without re-slicing!
        cfg = self._make_server_config(auth_token="pixel-secret")
        pipeline = LivecamPipeline(cfg)
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        base_url = f"http://127.0.0.1:{port}"
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()

        try:
            with patch.dict(os.environ, {"GATEWAY_IP": ""}, clear=False):
                res_online = run_clip30_pass(
                    self.tmp_dir / "usb",
                    out_dir=outbox_dir,
                    state_dir=sbc_state,
                    duration_seconds=3.0,
                    post_pad_seconds=1.0,
                    push_url=f"http://{{gateway_ip}}:{port}/ingest/{{event_id}}/{{filename}}",
                    push_token="pixel-secret",
                    route_path=fake_route,
                )
            self.assertEqual(res_online.extracted, 0)  # Reused existing slice!
            self.assertEqual(res_online.pushed, 1)
            self.assertEqual(res_online.push_pending, 0)

            # Third pass is a complete idempotent no-op
            res_noop = watch_clip30_loop(
                self.tmp_dir / "usb",
                out_dir=outbox_dir,
                state_dir=sbc_state,
                max_iterations=1,
                push_url=f"http://{{gateway_ip}}:{port}/ingest/{{event_id}}/{{filename}}",
                push_token="pixel-secret",
                route_path=fake_route,
            )
            self.assertEqual(res_noop.skipped_existing, 1)

            # 3) Verify NO double-remuxing & ExportDash layout in BOTH recordings_dir and local_dir dest!
            ev_id = "2026-12-16_18-30-00"
            ingested_front = cfg.general.recordings_dir / ev_id / extracted_front.name
            dest_front = cfg.storage.local_dir.dest_dir / ev_id / extracted_front.name
            dest_ev_json = cfg.storage.local_dir.dest_dir / ev_id / "event.json"
            self.assertTrue(ingested_front.is_file())
            self.assertTrue(dest_front.is_file())
            self.assertTrue(dest_ev_json.is_file())
            self.assertEqual(hashlib.sha256(ingested_front.read_bytes()).hexdigest(), extracted_front_sha)
            self.assertEqual(hashlib.sha256(dest_front.read_bytes()).hexdigest(), extracted_front_sha)

            # 4) Verify SHA-256 deduplication on duplicate PUT (returns 200 deduplicated=True, still 6 jobs)
            auth_hdr = {"Authorization": "Bearer pixel-secret"}
            front_bytes = extracted_front.read_bytes()
            st_dup, dup_body = _http_json(
                f"{base_url}/ingest/{ev_id}/{extracted_front.name}",
                method="PUT",
                body=front_bytes,
                headers={
                    **auth_hdr,
                    "Content-Type": "video/mp4",
                    "X-SHA256": extracted_front_sha,
                },
            )
            self.assertEqual(st_dup, 200)
            self.assertTrue(dup_body["deduplicated"])
            self.assertEqual(len(pipeline.queue.list_event_jobs(ev_id)), 6)

            # 5) Verify > 64 KiB streaming chunked PUT /ingest bypasses MAX_POST_BODY_BYTES,
            #    while bad X-SHA256, unauthorized PUT, and path traversal fail safely!
            st_unauth, _ = _http_json(
                f"{base_url}/ingest/{ev_id}/event.json",
                method="PUT",
                body=b"{}",
                headers={"Content-Type": "application/json"},
            )
            self.assertEqual(st_unauth, 401)

            st_bad_sha, _ = _http_json(
                f"{base_url}/ingest/{ev_id}/{extracted_front.name}",
                method="PUT",
                body=front_bytes,
                headers={**auth_hdr, "Content-Type": "video/mp4", "X-SHA256": "0" * 64},
            )
            self.assertEqual(st_bad_sha, 400)

            st_bad_ext, _ = _http_json(
                f"{base_url}/ingest/{ev_id}/evil.sh",
                method="PUT",
                body=b"echo pwn",
                headers={**auth_hdr, "Content-Type": "application/octet-stream"},
            )
            self.assertEqual(st_bad_ext, 400)

            # Create a > 80 KiB valid MP4 and upload via Transfer-Encoding: chunked PUT /ingest!
            big_mp4 = _create_synthetic_tesla_raw_mp4(
                self.tmp_dir / "2026-12-16_19-00-00-front.mp4",
                width=640,
                height=480,
                duration_sec=5,
                fps=20,
                inject_sei=True,
            )
            big_bytes = big_mp4.read_bytes()
            self.assertGreater(len(big_bytes), 65536)
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
            try:
                conn.putrequest("PUT", "/ingest/chunked_big_event/2026-12-16_19-00-00-front.mp4")
                conn.putheader("Authorization", "Bearer pixel-secret")
                conn.putheader("Transfer-Encoding", "chunked")
                conn.putheader("Content-Type", "video/mp4")
                conn.putheader("X-SHA256", hashlib.sha256(big_bytes).hexdigest())
                conn.endheaders()
                for i in range(0, len(big_bytes), 16384):
                    piece = big_bytes[i : i + 16384]
                    conn.send(f"{len(piece):x}\r\n".encode("ascii") + piece + b"\r\n")
                conn.send(b"0\r\n\r\n")
                r_big = conn.getresponse()
                big_resp = json.loads(r_big.read().decode("utf-8"))
                self.assertEqual(r_big.status, 201)
                self.assertTrue(big_resp["job"]["has_sei"])
            finally:
                conn.close()

            # 6) Verify GET /events & GET /events/<event_id> & Web UI HTML
            with urllib.request.urlopen(f"{base_url}/", timeout=15) as ui_resp:
                ui_html = ui_resp.read().decode("utf-8")
            self.assertIn("multicam-grid", ui_html)
            self.assertIn("trim-export-btn", ui_html)
            self.assertIn("0x424242 SEI", ui_html)

            st_evs, evs_data = _http_json(f"{base_url}/events")
            self.assertEqual(st_evs, 200)
            self.assertGreaterEqual(len(evs_data["events"]), 2)

            st_ev1, ev1_data = _http_json(f"{base_url}/events/{ev_id}")
            self.assertEqual(st_ev1, 200)
            ev_obj = ev1_data["event"]
            self.assertEqual(ev_obj["camera_count"], 6)
            self.assertEqual(
                ev_obj["available_cameras"],
                ["front", "back", "left_repeater", "right_repeater", "left_pillar", "right_pillar"],
            )
            self.assertTrue(ev_obj["has_sei"])
            self.assertEqual(ev_obj["event_meta"]["street"], "Page Mill Rd")

            # 7) Lossless 6-Camera Event In/Out Trim (POST /events/<event_id>/trim) + FCPXML download!
            st_bad_trim, _ = _http_json(
                f"{base_url}/events/{ev_id}/trim",
                method="POST",
                body=json.dumps({"start_seconds": 2.5, "end_seconds": 1.0}).encode("utf-8"),
                headers=auth_hdr,
            )
            self.assertEqual(st_bad_trim, 400)

            st_missing_trim, _ = _http_json(
                f"{base_url}/events/nonexistent_event/trim",
                method="POST",
                body=json.dumps({"start_seconds": 0.0, "end_seconds": 1.0}).encode("utf-8"),
                headers=auth_hdr,
            )
            self.assertEqual(st_missing_trim, 404)

            st_trim, trim_data = _http_json(
                f"{base_url}/events/{ev_id}/trim",
                method="POST",
                body=json.dumps(
                    {
                        "start_seconds": 1.0,
                        "end_seconds": 3.0,
                        "cameras": ["front", "left_repeater"],
                        "note": "door-impact-trim",
                    }
                ).encode("utf-8"),
                headers=auth_hdr,
            )
            self.assertEqual(st_trim, 201)
            new_ev_id = trim_data["event_id"]
            self.assertEqual(len(trim_data["jobs"]), 2)
            for tj in trim_data["jobs"]:
                self.assertTrue(tj["has_sei"])
                self.assertTrue(is_faststart_mp4(Path(tj["local_path"])))

            # Download multicam FCPXML sidecar via GET /events/<new_ev_id>/fcpxml?token=...
            with urllib.request.urlopen(
                f"{base_url}/events/{new_ev_id}/fcpxml?token=pixel-secret", timeout=15
            ) as xml_resp:
                self.assertEqual(xml_resp.status, 200)
                xml_text = xml_resp.read().decode("utf-8")
            self.assertIn('<fcpxml version="1.10">', xml_text)
            self.assertIn('lane="1"', xml_text)
            self.assertIn("door-impact-trim", xml_text)

            # 8) Single-job lossless trim (`POST /jobs/<id>/trim`) on a captured Live-Cam job
            st_cap, cap_data = _http_json(
                f"{base_url}/trigger",
                method="POST",
                body=json.dumps({"duration": 2, "camera": "front"}).encode("utf-8"),
                headers=auth_hdr,
            )
            self.assertEqual(st_cap, 201)
            single_job_id = cap_data["job"]["id"]
            st_jtrim, jtrim_data = _http_json(
                f"{base_url}/jobs/{single_job_id}/trim",
                method="POST",
                body=json.dumps({"start_seconds": 0.0, "end_seconds": 1.0, "note": "job-trim"}).encode("utf-8"),
                headers=auth_hdr,
            )
            self.assertEqual(st_jtrim, 201)
            self.assertIsNotNone(jtrim_data["fcpxml_url"])
        finally:
            server.shutdown()
            server.close()
            pipeline.close()
            srv_thread.join(timeout=5)

    def test_watched_inbox_defer_incomplete_and_cli_clip30_and_ingest(self) -> None:
        env = self._base_env()
        cfg_path = self.tmp_dir / "config.toml"
        cfg_text = (
            render_default_config()
            .replace("notify = true", "notify = false")
            .replace('recordings_dir = "~/Videos/tesla-livecam"', f'recordings_dir = "{self.tmp_dir / "recordings"}"')
            .replace('inbox_dir = "~/Videos/tesla-livecam-inbox"', f'inbox_dir = "{self.tmp_dir / "inbox"}"')
            .replace('state_dir = "~/.local/share/tesla-livecam"', f'state_dir = "{self.tmp_dir / "state"}"')
            .replace('dest_dir = "~/Videos/tesla-livecam-edit"', f'dest_dir = "{self.tmp_dir / "dest"}"')
        )
        cfg_path.write_text(cfg_text, encoding="utf-8")

        # 1) CLI clip30 --once
        usb_dir = self.tmp_dir / "cli_usb" / "SavedClips" / "2026-12-16_20-00-00"
        _create_synthetic_tesla_raw_mp4(usb_dir / "2026-12-16_19-59-30-front.mp4", duration_sec=3)
        _create_synthetic_tesla_raw_mp4(usb_dir / "2026-12-16_19-59-30-back.mp4", duration_sec=3)

        inbox_dir = self.tmp_dir / "inbox"
        rc_c30, out_c30, err_c30 = _run_cli(
            [
                "--config",
                str(cfg_path),
                "--json",
                "clip30",
                "--once",
                "--usb-root",
                str(self.tmp_dir / "cli_usb"),
                "--out-dir",
                str(inbox_dir),
                "--duration",
                "2",
            ],
            env,
        )
        self.assertEqual(rc_c30, 0, err_c30)
        c30_data = json.loads(out_c30)
        self.assertEqual(c30_data["extracted"], 1)

        # Also place an unready partial file and a .syncthing.tmp file in inbox to verify safe deferral
        partial_mp4 = inbox_dir / "2026-12-16_20-00-00" / "2026-12-16_19-59-31-left_pillar.mp4"
        partial_mp4.write_bytes(b"\x00\x00\x00\x20ftypmp42partial")
        syncthing_tmp = inbox_dir / "2026-12-16_20-00-00" / ".syncthing.2026-12-16_19-59-31-right_pillar.mp4.tmp"
        syncthing_tmp.write_bytes(b"in-flight")

        # 2) CLI ingest scans inbox: ingests ready files, defers partial_mp4 without deleting it!
        rc_ing, out_ing, err_ing = _run_cli(
            ["--config", str(cfg_path), "--json", "ingest"],
            env,
        )
        self.assertEqual(rc_ing, 0, err_ing)
        ing_data = json.loads(out_ing)
        self.assertEqual(ing_data["ingested"], 3)  # event.json + front + back
        self.assertEqual(ing_data["deferred_unready"], 1)
        self.assertTrue(partial_mp4.exists())
        self.assertTrue(syncthing_tmp.exists())

        # 3) Verify SBC deployment templates exist and are non-empty
        for rel in (
            "contrib/sbc/tesla-clip30-watch.service",
            "contrib/sbc/glovebox-post-snapshot.sh",
            "contrib/sbc/pixel-home-wifi-upload.sh",
        ):
            p = REPO_ROOT / rel
            self.assertTrue(p.is_file(), f"Missing SBC template: {p}")
            self.assertGreater(p.stat().st_size, 0)

    def test_edge_cases_av_multitrack_trim_stdlib_probe_command_push_and_v020_migration(self) -> None:
        import re
        import shutil
        import sqlite3
        from tesla_livecam.media import probe_media_or_stdlib
        from tesla_livecam.queue import JobQueue
        from tesla_livecam.server import _render_web_ui_html

        # 1) Pure-stdlib probe_media_or_stdlib fallback when ffprobe binary is absent
        raw_mp4 = _create_synthetic_tesla_raw_mp4(self.tmp_dir / "stdlib_only.mp4", duration_sec=2)
        info = probe_media_or_stdlib(raw_mp4, ffprobe_bin="/nonexistent/ffprobe")
        self.assertEqual(info.width, 320)
        self.assertEqual(info.height, 240)
        self.assertEqual(info.codec, "h264")
        self.assertEqual(info.nb_frames, 20)

        # 2) Malformed event.json gracefully falls back to tail_fallback in clip30 + push_command_argv order
        bad_ev_dir = self.tmp_dir / "bad_ev_usb" / "SentryClips" / "2026-12-16_21-00-00"
        _create_synthetic_tesla_raw_mp4(bad_ev_dir / "2026-12-16_20-59-00-back.mp4", duration_sec=3)
        _create_synthetic_tesla_raw_mp4(bad_ev_dir / "2026-12-16_20-59-00-front.mp4", duration_sec=3)
        (bad_ev_dir / "event.json").write_text("{corrupt-json", encoding="utf-8")

        push_log = self.tmp_dir / "push_order.log"
        fake_route = self.tmp_dir / "route_cmd"
        gw_hex = f"{struct.unpack('=I', bytes([192, 168, 77, 1]))[0]:08X}"
        fake_route.write_text(
            f"Iface\tDestination\tGateway\tFlags\nwlan0\t00000000\t{gw_hex}\t0003\n",
            encoding="utf-8",
        )
        with patch.dict(os.environ, {"GATEWAY_IP": ""}, clear=False):
            c30_res = run_clip30_pass(
                self.tmp_dir / "bad_ev_usb",
                out_dir=self.tmp_dir / "cmd_outbox",
                state_dir=self.tmp_dir / "cmd_state",
                duration_seconds=2.0,
                push_command_argv=[
                    "python3",
                    "-c",
                    "import os, pathlib, sys; p = pathlib.Path(sys.argv[1]); p.write_text((p.read_text() if p.exists() else '') + f\"{sys.argv[2]}|{sys.argv[3]}|{os.environ.get('GATEWAY_IP')}\\n\")",
                    str(push_log),
                    "{camera}",
                    "{filename}",
                ],
                route_path=fake_route,
            )
        self.assertEqual(c30_res.extracted, 1)
        self.assertEqual(c30_res.pushed, 1)
        self.assertEqual(c30_res.bundles[0].anchor_mode, "tail_fallback")
        lines = push_log.read_text(encoding="utf-8").strip().splitlines()
        # event.json (meta) FIRST, then front, then back!
        self.assertEqual([ln.split("|")[0] for ln in lines], ["meta", "front", "back"])
        self.assertTrue(all(ln.endswith("|192.168.77.1") for ln in lines))

        # 3) Legacy v0.2.0 SQLite DB migration to v0.3.0 (adds event_id, has_sei, sei_json)
        v020_db = self.tmp_dir / "v020.db"
        conn = sqlite3.connect(v020_db)
        try:
            conn.executescript(
                """
                CREATE TABLE jobs (
                    id TEXT PRIMARY KEY,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    vehicle TEXT NOT NULL,
                    adapter TEXT NOT NULL,
                    source_detail TEXT NOT NULL,
                    local_path TEXT NOT NULL,
                    sidecar_path TEXT NOT NULL,
                    filename TEXT NOT NULL,
                    sha256 TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL,
                    duration_seconds REAL NOT NULL,
                    width INTEGER NOT NULL,
                    height INTEGER NOT NULL,
                    codec TEXT NOT NULL,
                    fps REAL NOT NULL,
                    nb_frames INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    backend TEXT NOT NULL,
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL,
                    next_retry_at TEXT,
                    last_error TEXT,
                    remote_id TEXT,
                    remote_uri TEXT,
                    uploaded_at TEXT,
                    note TEXT,
                    camera TEXT NOT NULL DEFAULT 'front',
                    fcpxml_path TEXT
                );
                INSERT INTO jobs (
                    id, created_at, updated_at, vehicle, adapter, source_detail,
                    local_path, sidecar_path, filename, sha256, size_bytes,
                    duration_seconds, width, height, codec, fps, nb_frames,
                    status, backend, attempt_count, max_attempts, camera
                ) VALUES (
                    'v020-1', '2026-12-29T00:00:00Z', '2026-12-29T00:00:00Z',
                    '2026 Model Y', 'fixture', 'testsrc2',
                    '/tmp/a.mp4', '/tmp/a.json', 'a.mp4', 'c', 123,
                    2.0, 320, 240, 'h264', 10.0, 20,
                    'uploaded', 'local_dir', 1, 5, 'front'
                );
                """
            )
            conn.commit()
        finally:
            conn.close()

        with JobQueue(v020_db) as q:
            j = q.get_job("v020-1")
            assert j is not None
            self.assertIsNone(j.event_id)
            self.assertFalse(j.has_sei)
            self.assertIsNone(j.sei_summary)

        # 4) Multi-track (Video + AAC Audio) single-job trim via POST /jobs/<id>/trim
        av_mp4 = self.tmp_dir / "av_clip.mp4"
        subprocess.run(
            [
                "ffmpeg",
                "-y",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc2=size=320x240:rate=10",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:sample_rate=48000",
                "-t",
                "3",
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                "-c:a",
                "aac",
                "-b:a",
                "128k",
                "-movflags",
                "+faststart",
                str(av_mp4),
            ],
            check=True,
        )
        cfg = self._make_server_config(auth_token="")
        cfg.capture.fixture.source_path = str(av_mp4)
        with LivecamPipeline(cfg) as pipe:
            av_job = pipe.capture_and_upload(duration_override=3, camera="cabin")
            from tesla_livecam.ingest import trim_single_job

            trimmed_av = trim_single_job(pipe, av_job.id, start_seconds=0.5, end_seconds=2.5)
            trimmed_path = Path(trimmed_av["job"]["local_path"])
            self.assertTrue(trimmed_path.is_file())
            av_info = probe_media_or_stdlib(trimmed_path)
            self.assertTrue(av_info.has_audio)

        # 5) Validate rendered Web Studio <script> syntax via deno if installed
        deno_bin = shutil.which("deno")
        if deno_bin:
            html = _render_web_ui_html()
            m_js = re.search(r"<script>(.*)</script>", html, re.S)
            self.assertIsNotNone(m_js)
            assert m_js is not None
            js_file = self.tmp_dir / "studio_check.js"
            js_file.write_text("if (false) {\n" + m_js.group(1) + "\n}\n", encoding="utf-8")
            js_proc = subprocess.run([deno_bin, "run", str(js_file)], capture_output=True, text=True, check=False)
            self.assertEqual(js_proc.returncode, 0, js_proc.stderr)

    def test_concurrent_6thread_put_ingest_duplicate_dedupe_and_fcpxml_contention(self) -> None:
        import concurrent.futures
        from tesla_livecam.ingest import refresh_event_multicam_fcpxml

        cfg = self._make_server_config(auth_token="race-secret")
        cfg.capture.ffprobe_bin = "/nonexistent/ffprobe"
        cams = ("front", "back", "left_repeater", "right_repeater", "left_pillar", "right_pillar")
        clip_payloads: dict[str, tuple[str, bytes, str]] = {}
        for cam in cams:
            raw_p = _create_synthetic_tesla_raw_mp4(
                self.tmp_dir / f"raw_{cam}.mp4",
                width=320 if cam == "front" else 160,
                height=240 if cam == "front" else 120,
                duration_sec=2,
                fps=10,
            )
            fast_p = self.tmp_dir / f"2026-12-16_22-00-00-{cam}.mp4"
            relocate_moov_to_faststart(raw_p, fast_p)
            data = fast_p.read_bytes()
            clip_payloads[cam] = (fast_p.name, data, hashlib.sha256(data).hexdigest())

        pipeline = LivecamPipeline(cfg)
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        base_url = f"http://127.0.0.1:{port}"
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()
        try:
            # 1) All 6 cameras uploaded simultaneously across 6 threads -> 0 500s, complete 6-cam FCPXML!
            barrier_6cam = threading.Barrier(6)

            def _put_cam(cam: str) -> tuple[int, dict]:
                fname, data, sha = clip_payloads[cam]
                barrier_6cam.wait()
                return _http_json(
                    f"{base_url}/ingest/parallel_6cam/{fname}",
                    method="PUT",
                    body=data,
                    headers={
                        "Authorization": "Bearer race-secret",
                        "Content-Type": "video/mp4",
                        "X-SHA256": sha,
                    },
                )

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                cam_results = list(pool.map(_put_cam, cams))
            for st_code, body in cam_results:
                self.assertEqual(st_code, 201, body)
            self.assertEqual(len(pipeline.queue.list_event_jobs("parallel_6cam")), 6)
            rec_xml = (cfg.general.recordings_dir / "parallel_6cam" / "parallel_6cam.fcpxml").read_text(encoding="utf-8")
            dst_xml = (cfg.storage.local_dir.dest_dir / "parallel_6cam" / "parallel_6cam.fcpxml").read_text(encoding="utf-8")
            self.assertEqual(rec_xml.count("camera:"), 6)
            self.assertEqual(dst_xml.count("camera:"), 6)

            # 2) 6 threads concurrently uploading the EXACT SAME duplicate clip -> strictly 1 DB job, 0 errors!
            barrier_dup = threading.Barrier(6)
            dup_fname, dup_data, dup_sha = clip_payloads["front"]

            def _put_dup(_idx: int) -> tuple[int, dict]:
                barrier_dup.wait()
                return _http_json(
                    f"{base_url}/ingest/parallel_dup/{dup_fname}",
                    method="PUT",
                    body=dup_data,
                    headers={
                        "Authorization": "Bearer race-secret",
                        "Content-Type": "video/mp4",
                        "X-SHA256": dup_sha,
                    },
                )

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                dup_results = list(pool.map(_put_dup, range(6)))
            statuses = [s for s, _ in dup_results]
            self.assertEqual(statuses.count(201), 1)
            self.assertEqual(statuses.count(200), 5)
            self.assertEqual(len(pipeline.queue.list_event_jobs("parallel_dup")), 1)

            # 3) 6 threads x 15 concurrent refresh_event_multicam_fcpxml calls -> 0 FileNotFoundError!
            def _hammer_fcpxml(_idx: int) -> None:
                for _ in range(15):
                    refresh_event_multicam_fcpxml(pipeline, "parallel_6cam")

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                list(pool.map(_hammer_fcpxml, range(6)))
        finally:
            server.shutdown()
            server.close()
            pipeline.close()
            srv_thread.join(timeout=5)

    def test_live_usb_partial_flush_guards_empty_teslacam_fallback_and_midnight_seam(self) -> None:
        teslacam = self.tmp_dir / "tesla_usb" / "TeslaCam"
        (teslacam / "SavedClips").mkdir(parents=True)
        (teslacam / "SentryClips").mkdir(parents=True)
        _create_synthetic_tesla_raw_mp4(
            teslacam / "RecentClips" / "2026-12-16" / "2026-12-16_23-59-56-front.mp4",
            duration_sec=4,
        )
        _create_synthetic_tesla_raw_mp4(
            teslacam / "RecentClips" / "2026-12-17" / "2026-12-17_00-00-00-front.mp4",
            duration_sec=4,
        )

        # --watch mode with empty SavedClips/SentryClips does NOT extract every RecentClips segment
        watch_res = watch_clip30_loop(
            self.tmp_dir / "tesla_usb",
            out_dir=self.tmp_dir / "watch_out",
            state_dir=self.tmp_dir / "watch_state",
            max_iterations=1,
        )
        self.assertEqual(watch_res.extracted, 0)

        # --once mode with empty SavedClips/SentryClips falls back to RecentClips and stitches across midnight!
        once_res = run_clip30_pass(
            self.tmp_dir / "tesla_usb",
            out_dir=self.tmp_dir / "once_out",
            state_dir=self.tmp_dir / "once_state",
            duration_seconds=6.0,
        )
        self.assertEqual(once_res.extracted, 1)
        self.assertEqual(
            once_res.bundles[0].clips[0].source_segments,
            ["2026-12-16_23-59-56-front.mp4", "2026-12-17_00-00-00-front.mp4"],
        )

        # Also test half-copied SavedClips BEFORE event.json is written (folder ts 16:04:50 vs segment 15:54:05)
        no_json_ev = self.tmp_dir / "no_json_usb" / "TeslaCam" / "SavedClips" / "2026-12-16_16-04-50"
        _create_synthetic_tesla_raw_mp4(no_json_ev / "2026-12-16_15-54-01-front.mp4", duration_sec=4)
        r_no_json = run_clip30_pass(
            self.tmp_dir / "no_json_usb",
            out_dir=self.tmp_dir / "no_json_out",
            state_dir=self.tmp_dir / "no_json_state",
            settle_ms=40,
        )
        self.assertEqual(r_no_json.extracted, 0)
        self.assertEqual(r_no_json.skipped_unready, 1)

        # Half-copied SavedClips folder: event.json trigger (16:04:32) is ahead of 15-54-01 -> deferred!
        live_ev = teslacam / "SavedClips" / "2026-12-16_16-04-50"
        for cam in ("front", "back", "left_repeater", "right_repeater", "left_pillar", "right_pillar"):
            _create_synthetic_tesla_raw_mp4(live_ev / f"2026-12-16_15-54-01-{cam}.mp4", duration_sec=4)
        (live_ev / "event.json").write_text('{"timestamp": "2026-12-16T16:04:32"}', encoding="utf-8")

        live_out = self.tmp_dir / "live_out"
        live_state = self.tmp_dir / "live_state"
        r_missing_seg = run_clip30_pass(
            self.tmp_dir / "tesla_usb", out_dir=live_out, state_dir=live_state, settle_ms=40
        )
        self.assertEqual(r_missing_seg.extracted, 0)
        self.assertEqual(r_missing_seg.skipped_unready, 1)

        # Now only back.mp4 of trigger segment 16-04-05 arrives (missing front + 4 cameras) -> still deferred!
        _create_synthetic_tesla_raw_mp4(live_ev / "2026-12-16_16-04-05-back.mp4", duration_sec=35, fps=2)
        r_partial_cams = run_clip30_pass(
            self.tmp_dir / "tesla_usb", out_dir=live_out, state_dir=live_state, settle_ms=40
        )
        self.assertEqual(r_partial_cams.extracted, 0)
        self.assertEqual(r_partial_cams.skipped_unready, 1)

        # Remaining 5 cameras of 16-04-05 finish flushing -> extracts all 6 cameras anchored on event_timestamp!
        for cam in ("front", "left_repeater", "right_repeater", "left_pillar", "right_pillar"):
            _create_synthetic_tesla_raw_mp4(live_ev / f"2026-12-16_16-04-05-{cam}.mp4", duration_sec=35, fps=2)
        r_complete = run_clip30_pass(
            self.tmp_dir / "tesla_usb",
            out_dir=live_out,
            state_dir=live_state,
            duration_seconds=10.0,
            post_pad_seconds=2.0,
            settle_ms=40,
        )
        self.assertEqual(r_complete.extracted, 1)
        self.assertEqual(r_complete.bundles[0].anchor_mode, "event_timestamp")
        self.assertEqual(r_complete.bundles[0].camera_count, 6)
        self.assertEqual(r_complete.bundles[0].clips[0].camera, "front")

    def test_event_mp4_preview_exclusion_cli_ingest_path_order_and_sbc_scripts(self) -> None:
        env = self._base_env()
        cfg = self._make_server_config(auth_token="script-secret")

        # 1) Raw Sentry folder with low-res event.mp4 via CLI `ingest --path <dir>`:
        #    must ignore event.mp4 (keeping 6 cameras) and ingest event.json FIRST so FCPXML gets city/street!
        raw_sentry = self.tmp_dir / "raw_sentry" / "2026-12-16_16-04-50"
        for cam in ("front", "back", "left_repeater", "right_repeater", "left_pillar", "right_pillar"):
            _create_synthetic_tesla_raw_mp4(raw_sentry / f"2026-12-16_16-04-05-{cam}.mp4", duration_sec=2)
        _create_synthetic_tesla_raw_mp4(raw_sentry / "event.mp4", width=640, height=415, duration_sec=1)
        (raw_sentry / "event.json").write_text('{"city": "Bayville", "street": "Ludlam Ave"}', encoding="utf-8")

        rc_ing, out_ing, err_ing = _run_cli(
            ["--json", "ingest", "--path", str(raw_sentry)],
            env,
        )
        self.assertEqual(rc_ing, 0, err_ing)
        ing_payload = json.loads(out_ing)
        self.assertEqual(ing_payload["ingested"], 7)  # event.json + 6 cameras (NOT event.mp4!)
        self.assertEqual(ing_payload["items"][0]["filename"], "event.json")
        self.assertTrue(ing_payload["items"][1]["filename"].endswith("-front.mp4"))
        fcpxml_txt = (
            Path(env["TESLA_LIVECAM_RECORDINGS_DIR"]) / "2026-12-16_16-04-50" / "2026-12-16_16-04-50.fcpxml"
        ).read_text(encoding="utf-8")
        self.assertIn("Ludlam Ave", fcpxml_txt)
        self.assertEqual(fcpxml_txt.count("camera:"), 6)

        # 2) CLI `clip30 --push-command` flag
        push_marker = self.tmp_dir / "cli_push_cmd.txt"
        rc_pc, _, err_pc = _run_cli(
            [
                "--json",
                "clip30",
                "--once",
                "--usb-root",
                str(raw_sentry),
                "--out-dir",
                str(self.tmp_dir / "pc_out"),
                "--duration",
                "2",
                "--push-command",
                f"python3 -c \"import pathlib, sys; pathlib.Path(sys.argv[1]).write_text(sys.argv[2])\" {push_marker} {{event_id}}",
            ],
            env,
        )
        self.assertEqual(rc_pc, 0, err_pc)
        self.assertEqual(push_marker.read_text(encoding="utf-8"), "2026-12-16_16-04-50")

        # 3) Execute contrib/sbc/glovebox-post-snapshot.sh & pixel-home-wifi-upload.sh end-to-end
        staging_dir = self.tmp_dir / "pixel_staging"
        env_sbc = {**os.environ, **env}
        env_sbc["TESLA_LIVECAM_SRC"] = str(REPO_ROOT / "src")
        env_sbc["TESLA_LIVECAM_CLIP30_OUT_DIR"] = str(staging_dir)
        env_sbc["TESLA_LIVECAM_STATE_DIR"] = str(self.tmp_dir / "sbc_hook_state")
        env_sbc["CLIP30_DURATION"] = "2"
        env_sbc["CLIP30_SETTLE_MS"] = "20"
        hook_proc = subprocess.run(
            ["bash", str(REPO_ROOT / "contrib" / "sbc" / "glovebox-post-snapshot.sh"), str(raw_sentry)],
            env=env_sbc,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(hook_proc.returncode, 0, hook_proc.stderr)
        (staging_dir / "2026-12-16_16-04-50" / "thumb.png").write_bytes(b"\x89PNG\r\n\x1a\nthumb")

        # Second bundle with an in-flight .syncthing.*.tmp file that MUST NOT be deleted by REMOVE_AFTER_UPLOAD=1!
        partial_bundle = staging_dir / "2026-12-16_23-00-00"
        _create_synthetic_tesla_raw_mp4(partial_bundle / "2026-12-16_23-00-00-front.mp4", duration_sec=2)
        inflight_tmp = partial_bundle / ".syncthing.2026-12-16_23-00-00-back.mp4.tmp"
        inflight_tmp.write_bytes(b"in-flight-syncthing-payload")

        pipeline = LivecamPipeline(cfg)
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()
        try:
            env_up = os.environ.copy()
            env_up["TESLA_PHONE_STAGING_DIR"] = str(staging_dir)
            env_up["TESLA_WORKSTATION_URL"] = f"http://127.0.0.1:{port}"
            env_up["TESLA_LIVECAM_SERVER_TOKEN"] = "script-secret"
            env_up["TESLA_REMOVE_AFTER_UPLOAD"] = "1"
            up_proc = subprocess.run(
                ["bash", str(REPO_ROOT / "contrib" / "sbc" / "pixel-home-wifi-upload.sh")],
                env=env_up,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(up_proc.returncode, 0, up_proc.stderr)
            self.assertFalse((staging_dir / "2026-12-16_16-04-50").exists())
            self.assertTrue((cfg.general.recordings_dir / "2026-12-16_16-04-50" / "thumb.png").is_file())
            self.assertTrue(inflight_tmp.is_file())
            self.assertFalse((partial_bundle / "2026-12-16_23-00-00-front.mp4").exists())
        finally:
            server.shutdown()
            server.close()
            pipeline.close()
            srv_thread.join(timeout=5)

    def test_web_studio_headless_chrome_6cam_playback_shortcuts_and_trim(self) -> None:
        import shutil
        import time

        chrome_bin = shutil.which("google-chrome-stable") or shutil.which("google-chrome")
        deno_bin = shutil.which("deno")
        if not chrome_bin or not deno_bin:
            return

        cfg = self._make_server_config(auth_token="browser-secret")
        inbox_ev = cfg.general.inbox_dir / "2026-12-16_23-30-00"
        for cam in ("front", "back", "left_repeater", "right_repeater", "left_pillar", "right_pillar"):
            _create_synthetic_tesla_raw_mp4(
                inbox_ev / f"2026-12-16_23-29-30-{cam}.mp4",
                width=320 if cam == "front" else 160,
                height=240 if cam == "front" else 120,
                duration_sec=4,
                fps=10,
            )
        (inbox_ev / "event.json").write_text('{"city": "Palo Alto", "street": "Deer Creek Rd"}', encoding="utf-8")

        pipeline = LivecamPipeline(cfg)
        from tesla_livecam.ingest import scan_inbox

        scan_inbox(pipeline, no_upload=True)
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()

        chrome_dir = self.tmp_dir / "chrome_cdp"
        chrome = subprocess.Popen(
            [
                chrome_bin,
                "--headless=new",
                "--no-sandbox",
                "--disable-gpu",
                "--autoplay-policy=no-user-gesture-required",
                f"--user-data-dir={chrome_dir}",
                "--remote-debugging-port=0",
                f"http://127.0.0.1:{port}/",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            dt_port_file = chrome_dir / "DevToolsActivePort"
            deadline = time.monotonic() + 10.0
            while not dt_port_file.is_file() and time.monotonic() < deadline:
                time.sleep(0.05)
            self.assertTrue(dt_port_file.is_file(), "Headless Chrome did not write DevToolsActivePort")
            cdp_port = int(dt_port_file.read_text(encoding="utf-8").splitlines()[0].strip())

            cdp_js = self.tmp_dir / "cdp_studio_test.js"
            cdp_js.write_text(
                f"""
const targets = await (await fetch("http://127.0.0.1:{cdp_port}/json/list")).json();
const page = targets.find(t => t.type === "page" && t.url.includes("127.0.0.1:{port}"));
if (!page) throw new Error("Missing page target");
const ws = new WebSocket(page.webSocketDebuggerUrl);
await new Promise((res, rej) => {{ ws.onopen = res; ws.onerror = rej; }});
let nextId = 1;
const pending = new Map();
const exceptions = [];
ws.onmessage = (ev) => {{
  const msg = JSON.parse(ev.data);
  if (msg.method === "Runtime.exceptionThrown") exceptions.push(msg.params);
  if (msg.id && pending.has(msg.id)) {{
    const p = pending.get(msg.id);
    pending.delete(msg.id);
    p(msg);
  }}
}};
function send(method, params = {{}}) {{
  const id = nextId++;
  ws.send(JSON.stringify({{ id, method, params }}));
  return new Promise((res) => pending.set(id, res));
}}
async function evalJs(expression) {{
  const r = await send("Runtime.evaluate", {{ expression, awaitPromise: true, returnByValue: true }});
  if (r.result?.exceptionDetails) throw new Error(JSON.stringify(r.result.exceptionDetails));
  return r.result?.result?.value;
}}
await send("Runtime.enable");
await new Promise(r => setTimeout(r, 350));

await evalJs(`(() => {{
  const inp = document.getElementById("token-input");
  inp.value = "browser-secret";
  inp.dispatchEvent(new Event("change", {{ bubbles: true }}));
}})()`);

let vids = [];
for (let i = 0; i < 40; i++) {{
  vids = await evalJs(`Array.from(document.querySelectorAll("#multicam-grid video")).map(v => ({{
    readyState: v.readyState, width: v.videoWidth, error: v.error ? v.error.code : null
  }}))`);
  if (vids.length === 6 && vids.every(v => v.readyState >= 1 && v.width > 0)) break;
  await new Promise(r => setTimeout(r, 120));
}}
await evalJs(`document.getElementById("step-fwd-gop-btn").click()`);
await new Promise(r => setTimeout(r, 200));
await evalJs(`document.dispatchEvent(new KeyboardEvent("keydown", {{ key: "i", bubbles: true }}))`);
for (let k = 0; k < 3; k++) await evalJs(`document.getElementById("step-fwd-gop-btn").click()`);
await new Promise(r => setTimeout(r, 200));
await evalJs(`document.dispatchEvent(new KeyboardEvent("keydown", {{ key: "o", bubbles: true }}))`);
const inOut = await evalJs(`({{ inVal: document.getElementById("trim-in-input").value, outVal: document.getElementById("trim-out-input").value }})`);

await evalJs(`(() => {{
  document.querySelectorAll("#trim-cam-checks input[type=checkbox]").forEach(cb => {{ cb.checked = false; }});
  document.getElementById("trim-export-btn").click();
}})()`);
const emptyErr = await evalJs(`document.getElementById("trim-status").textContent`);

await evalJs(`(() => {{
  document.querySelectorAll("#trim-cam-checks input[type=checkbox]").forEach(cb => {{
    cb.checked = (cb.value === "front" || cb.value === "back");
  }});
  document.getElementById("trim-export-btn").click();
}})()`);

let exported = null;
for (let i = 0; i < 40; i++) {{
  exported = await evalJs(`({{
    trimStatus: document.getElementById("trim-status").textContent,
    fcpxmlHidden: document.getElementById("trim-result-fcpxml").hidden,
    eventCount: document.getElementById("event-select").options.length,
    videoCount: document.querySelectorAll("#multicam-grid video").length,
  }})`);
  if (exported.eventCount === 2 && !exported.fcpxmlHidden) break;
  await new Promise(r => setTimeout(r, 120));
}}
console.log(JSON.stringify({{ vids, inOut, emptyErr, exported, exceptions }}));
ws.close();
""",
                encoding="utf-8",
            )
            res_proc = subprocess.run(
                [deno_bin, "run", "--allow-net", str(cdp_js)],
                capture_output=True,
                text=True,
                timeout=25,
                check=False,
            )
            self.assertEqual(res_proc.returncode, 0, res_proc.stderr)
            out = json.loads(res_proc.stdout.strip().splitlines()[-1])
            self.assertEqual(len(out["vids"]), 6)
            self.assertEqual(out["inOut"], {"inVal": "0.75", "outVal": "3.00"})
            self.assertIn("Select at least one camera", out["emptyErr"])
            self.assertEqual(out["exported"]["eventCount"], 2)
            self.assertEqual(out["exported"]["videoCount"], 2)
            self.assertFalse(out["exported"]["fcpxmlHidden"])
            self.assertIn("Exported lossless trim", out["exported"]["trimStatus"])
            self.assertEqual(out["exceptions"], [])
        finally:
            chrome.terminate()
            try:
                chrome.wait(timeout=5)
            except subprocess.TimeoutExpired:
                chrome.kill()
            if chrome.stdout:
                chrome.stdout.close()
            if chrome.stderr:
                chrome.stderr.close()
            server.shutdown()
            server.close()
            pipeline.close()
            srv_thread.join(timeout=5)

    def test_v040_corrupt_mp4_anti_oom_sei_resilience_and_power_loss_recovery(self) -> None:
        import struct
        from tesla_livecam.clip30 import _load_ledger, _save_ledger, cleanup_stale_part_files
        from tesla_livecam.mp4_slice import _make_box, extract_sei_telemetry, parse_mp4_segment

        # 1) Corrupt MP4 with giant stsz sample_count (0x7FFFFFFF) must raise MP4FormatError immediately (no OOM)
        ftyp = _make_box(b"ftyp", b"isom\x00\x00\x02\x00isommp41")
        mvhd = _make_box(b"mvhd", b"\x00" * 4 + struct.pack(">IIII", 0, 0, 1000, 1000) + b"\x00" * 80)
        tkhd = _make_box(b"tkhd", b"\x00" * 4 + struct.pack(">IIIIII", 0, 0, 1, 0, 1000, 0) + b"\x00" * 56)
        mdhd = _make_box(b"mdhd", b"\x00" * 4 + struct.pack(">IIII", 0, 0, 1000, 1000) + b"\x00" * 4)
        hdlr = _make_box(b"hdlr", b"\x00" * 8 + b"vide" + b"\x00" * 16)
        vmhd = _make_box(b"vmhd", b"\x00\x00\x00\x01" + b"\x00" * 8)
        dinf = _make_box(b"dinf", _make_box(b"dref", b"\x00\x00\x00\x00\x00\x00\x00\x01" + _make_box(b"url ", b"\x00\x00\x00\x01")))
        avc1_entry = _make_box(b"avc1", b"\x00" * 24 + struct.pack(">HH", 640, 480) + b"\x00" * 50)
        stsd = _make_box(b"stsd", struct.pack(">II", 0, 1) + avc1_entry)
        stts = _make_box(b"stts", struct.pack(">IIII", 0, 1, 0x7FFFFFFF, 33))
        stsc = _make_box(b"stsc", struct.pack(">IIIII", 0, 1, 1, 1, 1))
        stsz_bomb = _make_box(b"stsz", struct.pack(">III", 0, 16, 0x7FFFFFFF))
        stco = _make_box(b"stco", struct.pack(">III", 0, 1, 1024))
        stbl = _make_box(b"stbl", stsd + stts + stsc + stsz_bomb + stco)
        minf = _make_box(b"minf", vmhd + dinf + stbl)
        mdia = _make_box(b"mdia", mdhd + hdlr + minf)
        trak = _make_box(b"trak", tkhd + mdia)
        moov = _make_box(b"moov", mvhd + trak)
        mdat = _make_box(b"mdat", b"\x00" * 64)
        bomb_mp4 = self.tmp_dir / "stsz_bomb.mp4"
        bomb_mp4.write_bytes(ftyp + moov + mdat)
        with self.assertRaises(MP4FormatError):
            parse_mp4_segment(bomb_mp4)

        # 1b) Corrupt MP4 with stsc samples_per_chunk == 0 and huge stco chunk_count must raise MP4FormatError
        stsz_1 = _make_box(b"stsz", struct.pack(">IIII", 0, 0, 1, 16))
        stsc_zero = _make_box(b"stsc", struct.pack(">IIIII", 0, 1, 1, 0, 1))
        stbl_zero = _make_box(b"stbl", stsd + stts + stsc_zero + stsz_1 + stco)
        mp4_zero = self.tmp_dir / "stsc_zero.mp4"
        mp4_zero.write_bytes(
            ftyp
            + _make_box(b"moov", mvhd + _make_box(b"trak", tkhd + _make_box(b"mdia", mdhd + hdlr + _make_box(b"minf", vmhd + dinf + stbl_zero))))
            + mdat
        )
        with self.assertRaises(MP4FormatError):
            parse_mp4_segment(mp4_zero)

        stco_huge = _make_box(b"stco", struct.pack(">II", 0, 3_000_000))
        stbl_huge_co = _make_box(b"stbl", stsd + stts + stsc + stsz_1 + stco_huge)
        mp4_huge_co = self.tmp_dir / "stco_huge.mp4"
        mp4_huge_co.write_bytes(
            ftyp
            + _make_box(b"moov", mvhd + _make_box(b"trak", tkhd + _make_box(b"mdia", mdhd + hdlr + _make_box(b"minf", vmhd + dinf + stbl_huge_co))))
            + mdat
        )
        with self.assertRaises(MP4FormatError):
            parse_mp4_segment(mp4_huge_co)

        # 1c) Bogus calendar stamp filenames (e.g. 2026-99-99_99-99-99-front.mp4) must be skipped cleanly
        from tesla_livecam.clip30 import _collect_segments_in_dir

        bogus_dir = self.tmp_dir / "bogus_stamps"
        bogus_dir.mkdir(parents=True, exist_ok=True)
        (bogus_dir / "2026-99-99_99-99-99-front.mp4").write_bytes(b"bogus")
        (bogus_dir / "2026-12-30_10-00-00-front.mp4").write_bytes(b"valid_stamp")
        collected = _collect_segments_in_dir(bogus_dir)
        self.assertNotIn("2026-99-99_99-99-99", collected)
        self.assertIn("2026-12-30_10-00-00", collected)

        # 2) Corrupt SEI frame (overflow accel=1e200, invalid lat=999, negative speed=-20) alongside healthy SEI frame
        def _varint(v: int) -> bytes:
            out = bytearray()
            while True:
                b = v & 0x7F
                v >>= 7
                if v:
                    out.append(b | 0x80)
                else:
                    out.append(b)
                    break
            return bytes(out)

        def _make_sei_nal(pb: bytes) -> bytes:
            payload = b"\x42\x42\x42\x69" + pb
            hdr = bytes([0x06, 5]) + (b"\xff" * (len(payload) // 255)) + bytes([len(payload) % 255])
            return hdr + payload + b"\x80"

        # Corrupt frame: negative speed (-20), lat=999, accel_x=1e200 (would overflow ax*ax without math.hypot + cap)
        bad_pb = (
            _varint((4 << 3) | 5) + struct.pack("<f", -20.0)
            + _varint((11 << 3) | 1) + struct.pack("<d", 999.0)
            + _varint((12 << 3) | 1) + struct.pack("<d", -999.0)
            + _varint((14 << 3) | 1) + struct.pack("<d", 1e200)
        )
        # Healthy frame: gear=1 (DRIVE), speed=25.0 m/s, lat=37.3947, lon=-122.1503, accel_x=1.5
        good_pb = (
            _varint((1 << 3) | 0) + _varint(1)
            + _varint((2 << 3) | 0) + _varint(1)
            + _varint((4 << 3) | 5) + struct.pack("<f", 25.0)
            + _varint((11 << 3) | 1) + struct.pack("<d", 37.3947)
            + _varint((12 << 3) | 1) + struct.pack("<d", -122.1503)
            + _varint((14 << 3) | 1) + struct.pack("<d", 1.5)
        )
        nal_bad_sei = _make_sei_nal(bad_pb)
        nal_corrupt_sei = b"\x06\x05\x05\x42\x42\x42\x69\xff"  # truncated varint
        nal_good_sei = _make_sei_nal(good_pb)
        sample1 = struct.pack(">I", len(nal_bad_sei)) + nal_bad_sei + struct.pack(">I", len(nal_corrupt_sei)) + nal_corrupt_sei
        sample2 = struct.pack(">I", 0x00FFFFFF) + b"\x00\x01\x02"  # truncated NAL length
        sample3 = struct.pack(">I", len(nal_good_sei)) + nal_good_sei

        # Build a valid 3-sample MP4 carrying all 3 samples
        samples_blob = sample1 + sample2 + sample3
        stts_ok = _make_box(b"stts", struct.pack(">IIII", 0, 1, 3, 33))
        stsc_ok = _make_box(b"stsc", struct.pack(">IIIII", 0, 1, 1, 3, 1))
        stsz_ok = _make_box(b"stsz", struct.pack(">IIIIII", 0, 0, 3, len(sample1), len(sample2), len(sample3)))
        mdat_sei = _make_box(b"mdat", samples_blob)
        stco_off = len(ftyp) + 8  # will patch exact offset after building moov
        stco_placeholder = _make_box(b"stco", struct.pack(">III", 0, 1, 0))
        stbl_sei = _make_box(b"stbl", stsd + stts_ok + stsc_ok + stsz_ok + stco_placeholder)
        moov_sei_0 = _make_box(b"moov", mvhd + _make_box(b"trak", tkhd + _make_box(b"mdia", mdhd + hdlr + _make_box(b"minf", vmhd + dinf + stbl_sei))))
        real_mdat_data_off = len(ftyp) + len(moov_sei_0) + 8
        stco_real = _make_box(b"stco", struct.pack(">III", 0, 1, real_mdat_data_off))
        stbl_sei = _make_box(b"stbl", stsd + stts_ok + stsc_ok + stsz_ok + stco_real)
        moov_sei = _make_box(b"moov", mvhd + _make_box(b"trak", tkhd + _make_box(b"mdia", mdhd + hdlr + _make_box(b"minf", vmhd + dinf + stbl_sei))))
        sei_mp4 = self.tmp_dir / "mixed_sei.mp4"
        sei_mp4.write_bytes(ftyp + moov_sei + mdat_sei)

        sei_summary = extract_sei_telemetry(sei_mp4)
        self.assertTrue(sei_summary.has_sei)
        self.assertGreaterEqual(sei_summary.corrupt_sei_frames, 2)
        self.assertEqual(sei_summary.gear_states, ["DRIVE"])
        self.assertAlmostEqual(sei_summary.max_speed_mps or 0.0, 25.0, places=2)
        self.assertAlmostEqual(sei_summary.first_lat or 0.0, 37.3947, places=4)
        self.assertAlmostEqual(sei_summary.peak_accel_mps2 or 0.0, 1.5, places=2)

        # 3) Orphaned power-loss temp cleanup prunes .part/.remux/.ingest temps while preserving Syncthing & final MP4s
        orphan_dir = self.tmp_dir / "orphan_test"
        ev_sub = orphan_dir / "2026-12-30_10-00-00"
        ev_sub.mkdir(parents=True, exist_ok=True)
        orphan1 = ev_sub / ".clip-front.mp4.part.4242.deadbeef.tmp"
        orphan2 = ev_sub / ".clip-back.mp4.remux.4242.deadbeef.part.mp4"
        orphan3 = ev_sub / ".clip-left.mp4.ingest.4242.deadbeef.part"
        syncthing_tmp = ev_sub / ".syncthing.clip-back.mp4.tmp"
        good_clip = ev_sub / "clip-front.mp4"
        orphan1.write_bytes(b"half-written")
        orphan2.write_bytes(b"half-remuxed")
        orphan3.write_bytes(b"half-ingested")
        syncthing_tmp.write_bytes(b"in-flight")
        good_clip.write_bytes(b"valid")
        pruned = cleanup_stale_part_files(orphan_dir)
        self.assertEqual(pruned, 3)
        self.assertFalse(orphan1.exists())
        self.assertFalse(orphan2.exists())
        self.assertFalse(orphan3.exists())
        self.assertTrue(syncthing_tmp.is_file())
        self.assertTrue(good_clip.is_file())

        # 4) Ledger backup recovery on power-loss JSON truncation & preserving valid .bak when primary is corrupt
        ledger_p = self.tmp_dir / "clip30_state.json"
        bak_p = self.tmp_dir / "clip30_state.json.bak"
        _save_ledger(ledger_p, {"ev_1": {"extracted": True, "pushed": True}})
        _save_ledger(ledger_p, {"ev_1": {"extracted": True, "pushed": True}, "ev_2": {"extracted": True, "pushed": False}})
        ledger_p.write_text("{corrupt truncated json", encoding="utf-8")
        recovered = _load_ledger(ledger_p)
        self.assertIn("ev_1", recovered)
        # Next save while primary is corrupt MUST NOT overwrite valid .bak with corrupt bytes!
        _save_ledger(ledger_p, {**recovered, "ev_3": {"extracted": True, "pushed": False}})
        self.assertIn("ev_1", json.loads(bak_p.read_text(encoding="utf-8"))["events"])
        self.assertIn("ev_3", _load_ledger(ledger_p))

        # 5) Mandatory hardware rule: Radxa Cubie A7 ONLY (zero Radxa Cubie A7Z occurrences!)
        for rel in (
            "README.md",
            "docs/SETUP.md",
            "contrib/sbc/glovebox-post-snapshot.sh",
            "contrib/sbc/tesla-clip30-watch.service",
            "src/tesla_livecam/clip30.py",
            "src/tesla_livecam/mp4_slice.py",
            "src/tesla_livecam/doctor.py",
        ):
            txt = (REPO_ROOT / rel).read_text(encoding="utf-8")
            self.assertNotIn("A7Z", txt.upper(), f"Forbidden A7Z hardware string found in {rel}")


if __name__ == "__main__":
    unittest.main()
