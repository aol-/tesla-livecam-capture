from __future__ import annotations

import hashlib
import json
import os
import stat
import struct
import subprocess
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from tesla_livecam.capture import (
    AdbCaptureAdapter,
    CommandCaptureAdapter,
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
    build_recording_paths,
    compute_sha256,
    probe_media,
    update_sidecar_from_job,
)
from tesla_livecam.models import JobRecord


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
