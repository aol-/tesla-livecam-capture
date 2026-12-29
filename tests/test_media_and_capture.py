from __future__ import annotations

import hashlib
import json
import os
import stat
import struct
import subprocess
import tempfile
import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from tesla_livecam.capture import (
    AdbCaptureAdapter,
    CommandCaptureAdapter,
    StreamCaptureAdapter,
    capture_recording,
)
from tesla_livecam.config import load_config
from tesla_livecam.errors import (
    AdapterUnavailableError,
    CaptureError,
    ConfigError,
    MediaValidationError,
)
from tesla_livecam.media import (
    build_fcpxml,
    build_recording_paths,
    compute_sha256,
    normalize_to_faststart,
    probe_media,
    update_sidecar_from_job,
    write_fcpxml,
)
from tesla_livecam.models import JobRecord, MediaInfo


def _iter_mp4_boxes(path: Path) -> list[tuple[str, int]]:
    """Parse top-level MP4 box types and byte offsets to verify faststart (moov before mdat)."""
    data = path.read_bytes()
    boxes: list[tuple[str, int]] = []
    offset = 0
    total = len(data)
    while offset + 8 <= total:
        size = struct.unpack(">I", data[offset : offset + 4])[0]
        box_type = data[offset + 4 : offset + 8].decode("latin-1")
        boxes.append((box_type, offset))
        if size == 0:
            break
        if size == 1:
            if offset + 16 > total:
                break
            size = struct.unpack(">Q", data[offset + 8 : offset + 16])[0]
        if size < 8:
            break
        offset += size
    return boxes


def _write_mock_adb_script(script_path: Path) -> None:
    script = '''#!/usr/bin/env python3
import os
import pathlib
import sys

log_path = os.environ.get("MOCK_ADB_LOG")
if log_path:
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write(" ".join(sys.argv[1:]) + "\\n")

args = sys.argv[1:]
# Strip optional -s <serial>
serial = None
if len(args) >= 2 and args[0] == "-s":
    serial = args[1]
    args = args[2:]

if not args:
    sys.exit(1)

cmd = args[0]
if cmd == "devices":
    mode = os.environ.get("MOCK_ADB_DEVICES_MODE", "single")
    print("List of devices attached")
    if mode == "none":
        pass
    elif mode == "unauthorized":
        print("SER12345\\tunauthorized")
    elif mode == "offline":
        print("SER12345\\toffline")
    elif mode == "multiple":
        print("DEV1\\tdevice")
        print("DEV2\\tdevice")
    else:
        print("DEV1\\tdevice")
    sys.exit(0)

if cmd == "exec-out":
    sample_file = os.environ.get("MOCK_ADB_SAMPLE_FILE")
    if sample_file and os.path.exists(sample_file):
        sys.stdout.buffer.write(pathlib.Path(sample_file).read_bytes())
    else:
        sys.stdout.buffer.write(b"\\x00\\x00\\x00\\x01fake-h264-stream")
    sys.exit(0)

if cmd == "shell":
    if len(args) >= 2 and args[1] == "monkey":
        mode = os.environ.get("MOCK_ADB_MONKEY_MODE", "ok")
        if mode == "fail_exit":
            print("monkey error", file=sys.stderr)
            sys.exit(2)
        if mode == "no_activities":
            print("** No activities found to run, monkey aborted.")
            sys.exit(0)
        sys.exit(0)
    if len(args) >= 2 and args[1] == "screenrecord":
        if os.environ.get("MOCK_ADB_SCREENRECORD_FAIL") == "1":
            print("screenrecord failed", file=sys.stderr)
            sys.exit(1)
        sys.exit(0)
    if len(args) >= 2 and args[1] == "rm":
        sys.exit(0)
    sys.exit(0)

if cmd == "pull":
    if os.environ.get("MOCK_ADB_PULL_FAIL") == "1":
        print("pull failed", file=sys.stderr)
        sys.exit(1)
    dest = pathlib.Path(args[-1])
    sample_file = os.environ.get("MOCK_ADB_SAMPLE_FILE")
    if sample_file and os.path.exists(sample_file):
        dest.write_bytes(pathlib.Path(sample_file).read_bytes())
    else:
        dest.write_bytes(b"fake-pulled-mp4")
    sys.exit(0)

sys.exit(0)
'''
    script_path.write_text(script, encoding="utf-8")
    script_path.chmod(script_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


class TestMediaAndFixtureCapture(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_config(self):
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith("TESLA_LIVECAM_")
        }
        env["HOME"] = str(self.tmp_dir / "home")
        env["XDG_CONFIG_HOME"] = str(self.tmp_dir / "xdg")
        env["TESLA_LIVECAM_RECORDINGS_DIR"] = str(self.tmp_dir / "recordings")
        env["TESLA_LIVECAM_STATE_DIR"] = str(self.tmp_dir / "state")
        env["TESLA_LIVECAM_LOCAL_DEST_DIR"] = str(self.tmp_dir / "dest")
        with patch.dict(os.environ, env, clear=True):
            cfg = load_config()
        cfg.general.notify = False
        cfg.capture.resolution = "320x240"
        cfg.capture.fps = 10
        cfg.capture.duration_seconds = 1
        return cfg

    def test_real_ffmpeg_fixture_capture_faststart_and_sidecar(self) -> None:
        cfg = self._base_config()
        res = capture_recording(cfg, note="highway lane cut-in")

        self.assertTrue(res.media_path.exists())
        self.assertTrue(res.sidecar_path.exists())
        self.assertRegex(
            res.media_path.name,
            r"^\d{4}-\d{2}-\d{2}_\d{2}-\d{2}-\d{2}_model-y_livecam\.mp4$",
        )
        self.assertGreater(res.media_info.size_bytes, 0)
        self.assertEqual(res.media_path.stat().st_size, res.media_info.size_bytes)
        self.assertEqual(res.media_info.codec, "h264")
        self.assertGreater(res.media_info.duration_seconds, 0.0)
        self.assertGreater(res.media_info.nb_frames, 0)

        # Verify via independent ffprobe invocation
        proc = subprocess.run(
            ["ffprobe", "-v", "error", "-show_format", "-show_streams", "-of", "json", str(res.media_path)],
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        )
        probe_data = json.loads(proc.stdout)
        video_streams = [s for s in probe_data["streams"] if s.get("codec_type") == "video"]
        self.assertEqual(len(video_streams), 1)
        self.assertEqual(video_streams[0]["codec_name"], "h264")
        self.assertGreater(float(probe_data["format"]["duration"]), 0.0)
        self.assertGreater(int(video_streams[0]["nb_frames"]), 0)

        # Verify faststart (moov atom before mdat atom)
        boxes = dict(_iter_mp4_boxes(res.media_path))
        self.assertIn("moov", boxes)
        self.assertIn("mdat", boxes)
        self.assertLess(boxes["moov"], boxes["mdat"])

        # Verify sidecar JSON contents & SHA-256 match
        expected_sha = hashlib.sha256(res.media_path.read_bytes()).hexdigest()
        self.assertEqual(res.media_info.sha256, expected_sha)
        self.assertEqual(compute_sha256(res.media_path), expected_sha)
        sidecar = json.loads(res.sidecar_path.read_text(encoding="utf-8"))
        self.assertEqual(sidecar["sha256"], expected_sha)
        self.assertEqual(sidecar["upload_status"], "captured")
        self.assertEqual(sidecar["vehicle"], "2026 Model Y")
        self.assertEqual(sidecar["note"], "highway lane cut-in")
        self.assertGreater(sidecar["nb_frames"], 0)

    def test_fixture_with_source_path_and_missing_source(self) -> None:
        cfg = self._base_config()
        first = capture_recording(cfg)
        source_copy = self.tmp_dir / "source_clip.mp4"
        source_copy.write_bytes(first.media_path.read_bytes())

        cfg2 = self._base_config()
        cfg2.general.recordings_dir = self.tmp_dir / "rec2"
        cfg2.capture.fixture.source_path = str(source_copy)
        second = capture_recording(cfg2)
        self.assertTrue(second.media_path.exists())
        self.assertGreater(second.media_info.size_bytes, 0)

        cfg2.capture.fixture.source_path = str(self.tmp_dir / "does-not-exist.mp4")
        with self.assertRaises(AdapterUnavailableError):
            capture_recording(cfg2)

    def test_build_recording_paths_collision_and_slug_validation(self) -> None:
        rec_dir = self.tmp_dir / "paths"
        rec_dir.mkdir()
        ts = datetime(2026, 12, 29, 18, 45, 0, tzinfo=timezone.utc)

        mp4_0, json_0 = build_recording_paths(rec_dir, "model-y", ts=ts)
        self.assertEqual(mp4_0.name, "2026-12-29_18-45-00_model-y_livecam.mp4")
        self.assertEqual(json_0.name, "2026-12-29_18-45-00_model-y_livecam.json")
        mp4_0.write_bytes(b"1")

        mp4_1, _ = build_recording_paths(rec_dir, "model-y", ts=ts)
        self.assertEqual(mp4_1.name, "2026-12-29_18-45-00_model-y_livecam_01.mp4")
        mp4_1.write_bytes(b"2")

        mp4_2, _ = build_recording_paths(rec_dir, "model-y", ts=ts)
        self.assertEqual(mp4_2.name, "2026-12-29_18-45-00_model-y_livecam_02.mp4")

        # Collision with .fcpxml file alone must also advance index
        fcpxml_2 = mp4_2.with_suffix(".fcpxml")
        fcpxml_2.write_text("<fcpxml/>", encoding="utf-8")
        mp4_3, _ = build_recording_paths(rec_dir, "model-y", ts=ts)
        self.assertEqual(mp4_3.name, "2026-12-29_18-45-00_model-y_livecam_03.mp4")

        with self.assertRaises(ConfigError):
            build_recording_paths(rec_dir, "../bad", ts=ts)

    def test_corrupt_and_zero_byte_captures_rejected_and_cleaned_up(self) -> None:
        empty_mp4 = self.tmp_dir / "empty.mp4"
        empty_mp4.write_bytes(b"")
        with self.assertRaises(MediaValidationError):
            probe_media(empty_mp4)

        corrupt_mp4 = self.tmp_dir / "corrupt.mp4"
        corrupt_mp4.write_bytes(b"not a real mp4 file at all")
        with self.assertRaises(MediaValidationError):
            probe_media(corrupt_mp4)

        # End-to-end capture_recording with command adapter producing corrupt non-video bytes
        cfg = self._base_config()
        cfg.capture.adapter = "command"
        cfg.capture.command.argv = [
            "python3",
            "-c",
            "import sys, pathlib; pathlib.Path(sys.argv[1]).write_bytes(b'corrupt-garbage')",
            "{output_path}",
        ]
        with self.assertRaises((MediaValidationError, CaptureError)):
            capture_recording(cfg)

        # Zero corrupt artifacts or temp files left in recordings_dir
        leftovers = list(cfg.general.recordings_dir.glob("*"))
        self.assertEqual(leftovers, [])

    def test_update_sidecar_from_job_preserves_fields_and_noop_if_missing(self) -> None:
        sidecar_path = self.tmp_dir / "clip.json"
        sidecar_path.write_text(
            json.dumps({"sha256": "deadbeef", "note": "keep-me", "upload_status": "captured"}),
            encoding="utf-8",
        )
        job = JobRecord(
            id="job1",
            created_at="2026-12-29T18:45:00Z",
            updated_at="2026-12-29T18:45:05Z",
            vehicle="2026 Model Y",
            adapter="fixture",
            source_detail="testsrc2",
            local_path=str(self.tmp_dir / "clip.mp4"),
            sidecar_path=str(sidecar_path),
            filename="clip.mp4",
            sha256="deadbeef",
            size_bytes=123,
            duration_seconds=1.0,
            width=320,
            height=240,
            codec="h264",
            fps=10.0,
            nb_frames=10,
            status="uploaded",
            backend="local_dir",
            attempt_count=1,
            max_attempts=5,
            next_retry_at=None,
            last_error=None,
            remote_id=None,
            remote_uri="/dest/clip.mp4",
            uploaded_at="2026-12-29T18:45:05Z",
            note="keep-me",
        )
        update_sidecar_from_job(job)
        updated = json.loads(sidecar_path.read_text(encoding="utf-8"))
        self.assertEqual(updated["note"], "keep-me")
        self.assertEqual(updated["sha256"], "deadbeef")
        self.assertEqual(updated["upload_status"], "uploaded")
        self.assertEqual(updated["remote_uri"], "/dest/clip.mp4")

        # Missing sidecar is a safe no-op
        missing_job = JobRecord(**{**job.to_dict(), "sidecar_path": str(self.tmp_dir / "nonexistent.json")})
        update_sidecar_from_job(missing_job)

        # Round 2: fcpxml_remote_uri updates and preserves when omitted
        job_with_cam = JobRecord(**{**job.to_dict(), "camera": "front", "fcpxml_path": "/tmp/clip.fcpxml"})
        update_sidecar_from_job(job_with_cam, fcpxml_remote_uri="gdrive://fcpxml-123")
        updated_r2 = json.loads(sidecar_path.read_text(encoding="utf-8"))
        self.assertEqual(updated_r2["camera"], "front")
        self.assertEqual(updated_r2["fcpxml_path"], "/tmp/clip.fcpxml")
        self.assertEqual(updated_r2["fcpxml_remote_uri"], "gdrive://fcpxml-123")

        update_sidecar_from_job(job_with_cam, fcpxml_remote_uri=None)
        preserved = json.loads(sidecar_path.read_text(encoding="utf-8"))
        self.assertEqual(preserved["fcpxml_remote_uri"], "gdrive://fcpxml-123")

    def _make_synthetic_clip(self, filename: str, *, with_audio: bool) -> Path:
        out_path = self.tmp_dir / filename
        cmd = [
            "ffmpeg", "-y", "-v", "error",
            "-f", "lavfi", "-i", "testsrc2=size=160x120:rate=10",
        ]
        if with_audio:
            cmd.extend(["-f", "lavfi", "-i", "sine=frequency=880:sample_rate=48000"])
        cmd.extend(["-t", "1", "-c:v", "libx264", "-pix_fmt", "yuv420p"])
        if with_audio:
            cmd.extend(["-c:a", "aac", "-b:a", "128k"])
        cmd.append(str(out_path))
        subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=20)
        return out_path

    def test_normalize_and_stream_keep_audio_av_video_only_and_strip(self) -> None:
        av_src = self._make_synthetic_clip("av_src.mp4", with_audio=True)
        vo_src = self._make_synthetic_clip("vo_src.mp4", with_audio=False)

        # 1) normalize_to_faststart with keep_audio=True preserves AAC audio on A+V
        av_norm = self.tmp_dir / "av_norm.mp4"
        normalize_to_faststart(av_src, av_norm, keep_audio=True)
        av_info = probe_media(av_norm)
        self.assertTrue(av_info.has_audio)
        self.assertEqual(av_info.audio_codec, "aac")
        self.assertEqual(av_info.audio_sample_rate, 48000)
        self.assertGreater(av_info.audio_channels or 0, 0)

        # 2) normalize_to_faststart with keep_audio=True succeeds cleanly on video-only input
        vo_norm = self.tmp_dir / "vo_norm.mp4"
        normalize_to_faststart(vo_src, vo_norm, keep_audio=True)
        vo_info = probe_media(vo_norm)
        self.assertFalse(vo_info.has_audio)
        self.assertIsNone(vo_info.audio_codec)
        self.assertIsNone(vo_info.audio_sample_rate)
        self.assertIsNone(vo_info.audio_channels)

        # 3) normalize_to_faststart with keep_audio=False strips audio
        av_stripped = self.tmp_dir / "av_stripped.mp4"
        normalize_to_faststart(av_src, av_stripped, keep_audio=False)
        stripped_info = probe_media(av_stripped)
        self.assertFalse(stripped_info.has_audio)

        # 4) StreamCaptureAdapter with keep_audio=True (A+V and video-only) and keep_audio=False
        cfg = self._base_config()
        cfg.capture.adapter = "stream"
        cfg.capture.keep_audio = True
        cfg.capture.stream.url = str(av_src)
        res_av = capture_recording(cfg, camera="cabin")
        self.assertTrue(res_av.media_info.has_audio)
        self.assertEqual(res_av.media_info.audio_codec, "aac")
        self.assertEqual(res_av.camera, "cabin")

        cfg.capture.stream.url = str(vo_src)
        res_vo = capture_recording(cfg, camera="front")
        self.assertFalse(res_vo.media_info.has_audio)

        cfg.capture.keep_audio = False
        cfg.capture.stream.url = str(av_src)
        res_no_audio = capture_recording(cfg, camera="rear")
        self.assertFalse(res_no_audio.media_info.has_audio)

    def test_mp4_container_metadata_and_fcpxml_sidecar_on_capture(self) -> None:
        cfg = self._base_config()
        note_text = 'lane cut-in & <test> "quote"'
        res = capture_recording(cfg, note=note_text, camera="front")

        self.assertEqual(res.camera, "front")
        self.assertIsNotNone(res.fcpxml_path)
        assert res.fcpxml_path is not None
        self.assertTrue(res.fcpxml_path.is_file())
        self.assertEqual(res.fcpxml_path, res.media_path.with_suffix(".fcpxml"))

        # Verify MP4 container metadata via ffprobe -show_format
        proc = subprocess.run(
            ["ffprobe", "-v", "error", "-show_format", "-of", "json", str(res.media_path)],
            capture_output=True,
            text=True,
            check=True,
            timeout=15,
        )
        tags = json.loads(proc.stdout)["format"].get("tags", {})
        tags_lower = {k.lower(): v for k, v in tags.items()}
        self.assertIn("2026 Model Y Live-Cam (front)", tags_lower.get("title", ""))
        self.assertEqual(tags_lower.get("artist"), "2026 Model Y")
        self.assertTrue(bool(tags_lower.get("creation_time")))
        self.assertIn("camera=front; adapter=fixture", tags_lower.get("comment", ""))
        self.assertIn(note_text, tags_lower.get("comment", ""))

        # Verify sidecar JSON has Round 2 fields
        sidecar = json.loads(res.sidecar_path.read_text(encoding="utf-8"))
        self.assertEqual(sidecar["camera"], "front")
        self.assertEqual(sidecar["fcpxml_path"], str(res.fcpxml_path))
        self.assertIsNone(sidecar["fcpxml_remote_uri"])
        self.assertIn("has_audio", sidecar)

        # Verify FCPXML parses as valid XML v1.10
        root = ET.fromstring(res.fcpxml_path.read_text(encoding="utf-8"))
        self.assertEqual(root.tag, "fcpxml")
        self.assertEqual(root.attrib.get("version"), "1.10")

    def test_build_and_write_fcpxml_escaping_and_audio_rates(self) -> None:
        mp4_path = self.tmp_dir / "2026-12-29_18-45-00_model-y_livecam.mp4"
        vehicle = 'Model Y & <Special> "Ed"'
        note = 'Near miss <left> & "horn"'

        for rate, expected_rate in ((48000, "48k"), (44100, "44.1k"), (22050, None)):
            with self.subTest(rate=rate):
                info = MediaInfo(
                    path=mp4_path,
                    size_bytes=1024,
                    sha256="a" * 64,
                    duration_seconds=5.5,
                    width=1280,
                    height=720,
                    codec="h264",
                    fps=30.0,
                    nb_frames=165,
                    has_audio=True,
                    audio_codec="aac",
                    audio_sample_rate=rate,
                    audio_channels=2,
                )
                xml_text = build_fcpxml(
                    mp4_path,
                    info,
                    vehicle=vehicle,
                    created_at="2026-12-29T18:45:00Z",
                    camera="left_pillar",
                    note=note,
                )
                fcpxml_out = self.tmp_dir / f"test_{rate}.fcpxml"
                write_fcpxml(fcpxml_out, xml_text)
                self.assertTrue(fcpxml_out.is_file())
                self.assertEqual(list(self.tmp_dir.glob(f"{fcpxml_out.name}.tmp*")), [])

                root = ET.fromstring(fcpxml_out.read_text(encoding="utf-8"))
                self.assertEqual(root.tag, "fcpxml")
                self.assertEqual(root.attrib.get("version"), "1.10")
                asset = root.find("./resources/asset")
                assert asset is not None
                self.assertEqual(asset.attrib.get("hasVideo"), "1")
                self.assertEqual(asset.attrib.get("hasAudio"), "1")
                self.assertEqual(asset.attrib.get("audioChannels"), "2")
                if expected_rate is not None:
                    self.assertEqual(asset.attrib.get("audioRate"), expected_rate)
                else:
                    self.assertNotIn("audioRate", asset.attrib)

                marker = root.find(".//asset-clip/marker")
                assert marker is not None
                self.assertIn("left_pillar", marker.attrib.get("value", ""))
                self.assertEqual(marker.attrib.get("note"), note)

                keywords = {kw.attrib.get("value") for kw in root.findall(".//asset-clip/keyword")}
                self.assertIn(vehicle, keywords)
                self.assertIn("camera:left_pillar", keywords)

        # Video-only MediaInfo -> hasAudio="0" and no audioRate
        vo_info = MediaInfo(
            path=mp4_path,
            size_bytes=1024,
            sha256="a" * 64,
            duration_seconds=2.0,
            width=1280,
            height=720,
            codec="h264",
            fps=29.97,
            nb_frames=60,
            has_audio=False,
        )
        vo_xml = build_fcpxml(
            mp4_path,
            vo_info,
            vehicle="2026 Model Y",
            created_at="2026-12-29T18:45:00Z",
            camera="all",
        )
        vo_root = ET.fromstring(vo_xml)
        vo_asset = vo_root.find("./resources/asset")
        assert vo_asset is not None
        self.assertEqual(vo_asset.attrib.get("hasAudio"), "0")
        self.assertNotIn("audioRate", vo_asset.attrib)


class TestAdbAndCommandAdapters(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.mock_adb = self.tmp_dir / "adb"
        _write_mock_adb_script(self.mock_adb)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_config(self):
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith("TESLA_LIVECAM_")
        }
        env["HOME"] = str(self.tmp_dir / "home")
        env["XDG_CONFIG_HOME"] = str(self.tmp_dir / "xdg")
        env["TESLA_LIVECAM_RECORDINGS_DIR"] = str(self.tmp_dir / "recordings")
        env["TESLA_LIVECAM_STATE_DIR"] = str(self.tmp_dir / "state")
        with patch.dict(os.environ, env, clear=True):
            cfg = load_config()
        cfg.capture.adapter = "adb"
        cfg.capture.adb.adb_bin = str(self.mock_adb)
        return cfg

    def test_adb_missing_binary_raises_adapter_unavailable(self) -> None:
        cfg = self._base_config()
        cfg.capture.adb.adb_bin = "definitely-missing-adb-binary-xyz"
        adapter = AdbCaptureAdapter(cfg)
        with self.assertRaises(AdapterUnavailableError):
            adapter.capture(self.tmp_dir / "out.mp4", 5)

    def test_adb_duration_over_180_raises_config_error(self) -> None:
        cfg = self._base_config()
        adapter = AdbCaptureAdapter(cfg)
        with self.assertRaises(ConfigError):
            adapter.capture(self.tmp_dir / "out.mp4", 181)

    def test_adb_devices_parsing_errors_and_serial_selection(self) -> None:
        cfg = self._base_config()
        adapter = AdbCaptureAdapter(cfg)

        for mode in ("none", "unauthorized", "offline", "multiple"):
            with self.subTest(mode=mode):
                with patch.dict(os.environ, {"MOCK_ADB_DEVICES_MODE": mode}):
                    with self.assertRaises(AdapterUnavailableError):
                        adapter.capture(self.tmp_dir / f"{mode}.mp4", 2)

        # Setting explicit serial resolves multiple devices cleanly
        cfg.capture.adb.serial = "DEV2"
        log_file = self.tmp_dir / "adb_serial.log"
        out_path = self.tmp_dir / "dev2.h264"
        with patch.dict(
            os.environ,
            {"MOCK_ADB_DEVICES_MODE": "multiple", "MOCK_ADB_LOG": str(log_file)},
        ):
            detail, _ = AdbCaptureAdapter(cfg).capture(out_path, 2)
        self.assertIn("DEV2", detail)
        self.assertTrue(out_path.exists())
        self.assertGreater(out_path.stat().st_size, 0)

    def test_adb_exec_out_streaming_and_pull_temp_cleanup(self) -> None:
        cfg = self._base_config()
        sample = self.tmp_dir / "sample.h264"
        sample.write_bytes(b"\x00\x00\x00\x01MOCK-H264-BYTES-12345")

        # exec-out mode
        cfg.capture.adb.method = "exec-out"
        exec_out_path = self.tmp_dir / "exec_out.h264"
        with patch.dict(os.environ, {"MOCK_ADB_SAMPLE_FILE": str(sample)}):
            AdbCaptureAdapter(cfg).capture(exec_out_path, 3)
        self.assertEqual(exec_out_path.read_bytes(), sample.read_bytes())

        # pull mode success: remote temp file must be removed via shell rm -f
        cfg.capture.adb.method = "pull"
        pull_log_ok = self.tmp_dir / "pull_ok.log"
        pull_out_path = self.tmp_dir / "pull_ok.mp4"
        with patch.dict(
            os.environ,
            {"MOCK_ADB_SAMPLE_FILE": str(sample), "MOCK_ADB_LOG": str(pull_log_ok)},
        ):
            AdbCaptureAdapter(cfg).capture(pull_out_path, 3)
        self.assertEqual(pull_out_path.read_bytes(), sample.read_bytes())
        log_lines_ok = pull_log_ok.read_text(encoding="utf-8").splitlines()
        self.assertTrue(any("shell rm -f " in line for line in log_lines_ok))

        # pull mode failure: remote temp file STILL must be removed in finally
        pull_log_fail = self.tmp_dir / "pull_fail.log"
        with patch.dict(
            os.environ,
            {"MOCK_ADB_PULL_FAIL": "1", "MOCK_ADB_LOG": str(pull_log_fail)},
        ):
            with self.assertRaises(CaptureError):
                AdbCaptureAdapter(cfg).capture(self.tmp_dir / "pull_fail.mp4", 3)
        log_lines_fail = pull_log_fail.read_text(encoding="utf-8").splitlines()
        self.assertTrue(any("shell rm -f " in line for line in log_lines_fail))

    def test_adb_default_pull_mode_and_launch_tesla_app(self) -> None:
        cfg = self._base_config()
        self.assertEqual(cfg.capture.adb.method, "pull")
        self.assertFalse(cfg.capture.adb.launch_tesla_app)

        sample = self.tmp_dir / "sample_pull.mp4"
        sample.write_bytes(b"MOCK-PULL-DEFAULT-BYTES")

        # Default pull mode without launch_tesla_app does not invoke monkey
        log_no_launch = self.tmp_dir / "adb_no_launch.log"
        with patch.dict(
            os.environ,
            {"MOCK_ADB_SAMPLE_FILE": str(sample), "MOCK_ADB_LOG": str(log_no_launch)},
        ):
            detail, _ = AdbCaptureAdapter(cfg).capture(self.tmp_dir / "out1.mp4", 2)
        self.assertTrue(detail.startswith("adb:pull:"))
        lines_no_launch = log_no_launch.read_text(encoding="utf-8").splitlines()
        self.assertFalse(any("monkey" in line for line in lines_no_launch))
        self.assertTrue(any("shell screenrecord " in line for line in lines_no_launch))

        # With launch_tesla_app=True, monkey runs BEFORE screenrecord
        cfg.capture.adb.launch_tesla_app = True
        log_launch = self.tmp_dir / "adb_launch.log"
        with patch.dict(
            os.environ,
            {"MOCK_ADB_SAMPLE_FILE": str(sample), "MOCK_ADB_LOG": str(log_launch)},
        ):
            AdbCaptureAdapter(cfg).capture(self.tmp_dir / "out2.mp4", 2)
        lines_launch = log_launch.read_text(encoding="utf-8").splitlines()
        monkey_idxs = [
            i for i, line in enumerate(lines_launch)
            if "shell monkey -p com.teslamotors.tesla -c android.intent.category.LAUNCHER 1" in line
        ]
        rec_idxs = [i for i, line in enumerate(lines_launch) if "shell screenrecord " in line]
        self.assertEqual(len(monkey_idxs), 1)
        self.assertEqual(len(rec_idxs), 1)
        self.assertLess(monkey_idxs[0], rec_idxs[0])

        # Failure handling when monkey exits non-zero or prints No activities found
        for fail_mode in ("fail_exit", "no_activities"):
            with self.subTest(fail_mode=fail_mode):
                with patch.dict(os.environ, {"MOCK_ADB_MONKEY_MODE": fail_mode}):
                    with self.assertRaises(CaptureError):
                        AdbCaptureAdapter(cfg).capture(self.tmp_dir / f"out_{fail_mode}.mp4", 2)

    def test_command_adapter_validation_and_unknown_placeholder(self) -> None:
        cfg = self._base_config()
        cfg.capture.adapter = "command"

        cfg.capture.command.argv = []
        with self.assertRaises(ConfigError):
            CommandCaptureAdapter(cfg).capture(self.tmp_dir / "out.mp4", 2)

        cfg.capture.command.argv = ["echo", "{unknown_placeholder}"]
        with self.assertRaises(ConfigError):
            CommandCaptureAdapter(cfg).capture(self.tmp_dir / "out.mp4", 2)

        # Valid command producing real video via ffmpeg
        cfg.capture.command.argv = [
            "ffmpeg",
            "-y",
            "-v",
            "error",
            "-f",
            "lavfi",
            "-i",
            "testsrc2=size=320x240:rate=10",
            "-t",
            "{duration}",
            "-c:v",
            "libx264",
            "-pix_fmt",
            "yuv420p",
            "{output_path}",
        ]
        cfg.capture.duration_seconds = 1
        res = capture_recording(cfg)
        self.assertTrue(res.media_path.exists())
        self.assertGreater(res.media_info.size_bytes, 0)


if __name__ == "__main__":
    unittest.main()
