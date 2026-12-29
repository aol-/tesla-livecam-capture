from __future__ import annotations

import hashlib
import json
import os
import stat
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from tesla_livecam.capture import capture_recording
from tesla_livecam.config import load_config
from tesla_livecam.errors import ConfigError, UploadError
from tesla_livecam.models import JobRecord, JobStatus, UploadResult
from tesla_livecam.pipeline import LivecamPipeline
from tesla_livecam.queue import JobQueue
from tesla_livecam.storage import (
    CommandStorageBackend,
    GDriveStorageBackend,
    HttpStorageBackend,
    LocalDirStorageBackend,
)


class _MockUploadHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def _handle_upload(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""
        state = self.server.mock_state  # type: ignore[attr-defined]
        state["requests"].append(
            {
                "method": self.command,
                "path": self.path,
                "authorization": self.headers.get("Authorization"),
                "content_type": self.headers.get("Content-Type"),
                "body": body,
            }
        )
        if self.path.endswith(".json") and state.get("fail_sidecar"):
            status = 500
        else:
            status = state.get("status_code", 201)
        resp = b'{"ok":true}'
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(resp)))
        self.end_headers()
        self.wfile.write(resp)

    def do_PUT(self) -> None:  # noqa: N802
        self._handle_upload()

    def do_POST(self) -> None:  # noqa: N802
        self._handle_upload()


def _write_mock_gdrive_script(script_path: Path) -> None:
    script = '''#!/usr/bin/env python3
import json
import os
import sys

log_path = os.environ.get("MOCK_GDRIVE_LOG")
if log_path:
    with open(log_path, "a", encoding="utf-8") as fh:
        fh.write(json.dumps(sys.argv[1:]) + "\\n")

mode = os.environ.get("MOCK_GDRIVE_MODE", "ok")
if mode == "fail_exit":
    print("auth required: run gdrive auth login", file=sys.stderr)
    sys.exit(1)
if mode == "missing_id":
    print(json.dumps({"name": "uploaded.mp4"}))
    sys.exit(0)
if mode == "bad_json":
    print("not json at all")
    sys.exit(0)

target_arg = sys.argv[-1]
if target_arg.endswith(".json"):
    file_id = "gdrive-sidecar-123"
elif target_arg.endswith(".fcpxml"):
    file_id = "gdrive-fcpxml-456"
else:
    file_id = "gdrive-file-999"
print(json.dumps({"id": file_id}))
sys.exit(0)
'''
    script_path.write_text(script, encoding="utf-8")
    script_path.chmod(script_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


class TestStorageBackends(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_config_and_job(self, *, generate_fcpxml: bool = True, camera: str = "all") -> tuple[object, JobRecord]:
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
        cfg.storage.generate_fcpxml = generate_fcpxml

        cap = capture_recording(cfg, camera=camera)
        with JobQueue(cfg.general.state_dir / "queue.db") as queue:
            job = queue.enqueue(cap, backend="local_dir", max_attempts=3)
        return cfg, job

    def test_local_dir_atomic_copy_sha256_and_sidecar(self) -> None:
        cfg, job = self._make_config_and_job()
        backend = LocalDirStorageBackend(cfg)
        res = backend.upload(job)

        dest_mp4 = cfg.storage.local_dir.dest_dir / job.filename
        dest_json = dest_mp4.with_suffix(".json")
        dest_fcpxml = dest_mp4.with_suffix(".fcpxml")
        self.assertTrue(dest_mp4.exists())
        self.assertTrue(dest_json.exists())
        self.assertTrue(dest_fcpxml.exists())
        self.assertEqual(res.backend, "local_dir")
        self.assertEqual(res.remote_uri, str(dest_mp4))
        self.assertEqual(res.fcpxml_remote_uri, str(dest_fcpxml))
        self.assertEqual(res.bytes_uploaded, job.size_bytes)

        src_sha = hashlib.sha256(Path(job.local_path).read_bytes()).hexdigest()
        dst_sha = hashlib.sha256(dest_mp4.read_bytes()).hexdigest()
        self.assertEqual(src_sha, job.sha256)
        self.assertEqual(dst_sha, src_sha)
        assert job.fcpxml_path is not None
        self.assertEqual(dest_fcpxml.read_bytes(), Path(job.fcpxml_path).read_bytes())
        self.assertEqual(list(cfg.storage.local_dir.dest_dir.glob("*.part*")), [])

    def test_local_dir_cleans_part_file_on_simulated_verification_failure(self) -> None:
        cfg, job = self._make_config_and_job()
        # Corrupt expected SHA-256 on JobRecord to simulate post-copy integrity mismatch
        bad_job = JobRecord(**{**job.to_dict(), "sha256": "0" * 64})
        backend = LocalDirStorageBackend(cfg)
        with self.assertRaises(UploadError):
            backend.upload(bad_job)

        dest_mp4 = cfg.storage.local_dir.dest_dir / job.filename
        self.assertFalse(dest_mp4.exists())
        self.assertEqual(list(cfg.storage.local_dir.dest_dir.glob("*.part*")), [])

        # Missing source file -> UploadError
        Path(job.local_path).unlink()
        with self.assertRaises(UploadError):
            backend.upload(job)

    def test_http_storage_backend_put_post_sidecar_and_errors(self) -> None:
        cfg, job = self._make_config_and_job()
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockUploadHandler)
        server.mock_state = {"requests": [], "status_code": 201, "fail_sidecar": False}  # type: ignore[attr-defined]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            # 1) PUT with {filename} placeholder and bearer token
            cfg.storage.backend = "http"
            cfg.storage.http.url = f"http://127.0.0.1:{port}/uploads/{{filename}}"
            cfg.storage.http.method = "PUT"
            cfg.storage.http.bearer_token = "tok-abc"
            cfg.storage.upload_sidecar = True

            res = HttpStorageBackend(cfg).upload(job)
            self.assertEqual(res.backend, "http")
            self.assertIn(job.filename, res.remote_uri)
            self.assertIsNotNone(res.sidecar_remote_uri)
            self.assertIsNotNone(res.fcpxml_remote_uri)

            reqs = server.mock_state["requests"]  # type: ignore[attr-defined]
            self.assertEqual(len(reqs), 3)
            self.assertEqual(reqs[0]["method"], "PUT")
            self.assertEqual(reqs[0]["path"], f"/uploads/{job.filename}")
            self.assertEqual(reqs[0]["authorization"], "Bearer tok-abc")
            self.assertEqual(reqs[0]["body"], Path(job.local_path).read_bytes())
            self.assertEqual(reqs[1]["path"], f"/uploads/{Path(job.sidecar_path).name}")
            assert job.fcpxml_path is not None
            self.assertEqual(reqs[2]["path"], f"/uploads/{Path(job.fcpxml_path).name}")
            self.assertEqual(reqs[2]["content_type"], "application/xml; charset=utf-8")
            self.assertEqual(reqs[2]["body"], Path(job.fcpxml_path).read_bytes())

            # 1b) generate_fcpxml=False sends 2 requests (.mp4 and .json only)
            server.mock_state["requests"].clear()  # type: ignore[attr-defined]
            cfg_no_xml, job_no_xml = self._make_config_and_job(generate_fcpxml=False)
            self.assertIsNone(job_no_xml.fcpxml_path)
            cfg_no_xml.storage.backend = "http"
            cfg_no_xml.storage.http.url = cfg.storage.http.url
            cfg_no_xml.storage.http.method = "PUT"
            cfg_no_xml.storage.http.bearer_token = "tok-abc"
            cfg_no_xml.storage.upload_sidecar = True
            res_no_xml = HttpStorageBackend(cfg_no_xml).upload(job_no_xml)
            self.assertIsNone(res_no_xml.fcpxml_remote_uri)
            self.assertEqual(len(server.mock_state["requests"]), 2)  # type: ignore[attr-defined]

            # 2) POST without {filename} placeholder + best-effort sidecar failure
            server.mock_state["requests"].clear()  # type: ignore[attr-defined]
            server.mock_state["fail_sidecar"] = True  # type: ignore[attr-defined]
            cfg.storage.http.url = f"http://127.0.0.1:{port}/ingest"
            cfg.storage.http.method = "POST"
            res2 = HttpStorageBackend(cfg).upload(job)
            self.assertEqual(res2.remote_uri, f"http://127.0.0.1:{port}/ingest/{job.filename}")
            self.assertIsNone(res2.sidecar_remote_uri)
            self.assertEqual(server.mock_state["requests"][0]["method"], "POST")  # type: ignore[attr-defined]

            # 3) Non-2xx on main MP4 raises UploadError
            server.mock_state["status_code"] = 500  # type: ignore[attr-defined]
            with self.assertRaises(UploadError):
                HttpStorageBackend(cfg).upload(job)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

    def test_gdrive_storage_backend_with_mock_script(self) -> None:
        cfg, job = self._make_config_and_job()
        bin_dir = self.tmp_dir / "bin"
        bin_dir.mkdir()
        mock_gdrive = bin_dir / "gdrive"
        _write_mock_gdrive_script(mock_gdrive)
        log_file = self.tmp_dir / "gdrive.log"

        cfg.storage.backend = "gdrive"
        cfg.storage.gdrive.gdrive_bin = "gdrive"
        cfg.storage.gdrive.folder_id = "folder-xyz"

        env_with_bin = os.environ.copy()
        env_with_bin["PATH"] = f"{bin_dir}:{env_with_bin.get('PATH', '')}"
        env_with_bin["MOCK_GDRIVE_LOG"] = str(log_file)

        with patch.dict(os.environ, env_with_bin, clear=True):
            res = GDriveStorageBackend(cfg).upload(job)
            self.assertEqual(res.backend, "gdrive")
            self.assertEqual(res.remote_id, "gdrive-file-999")
            self.assertIsNotNone(res.sidecar_remote_uri)
            self.assertEqual(res.fcpxml_remote_uri, "gdrive://gdrive-fcpxml-456")

            calls = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines()]
            self.assertIn("--parent", calls[0])
            self.assertIn("folder-xyz", calls[0])
            self.assertIn("--json", calls[0])

            for bad_mode in ("fail_exit", "missing_id", "bad_json"):
                with self.subTest(mode=bad_mode):
                    with patch.dict(os.environ, {**env_with_bin, "MOCK_GDRIVE_MODE": bad_mode}, clear=True):
                        with self.assertRaises(UploadError):
                            GDriveStorageBackend(cfg).upload(job)

        cfg.storage.gdrive.gdrive_bin = "nonexistent-gdrive-bin-xyz"
        with self.assertRaises(UploadError):
            GDriveStorageBackend(cfg).upload(job)

    def test_command_storage_backend(self) -> None:
        cfg, job = self._make_config_and_job(camera="front")
        cfg.storage.backend = "command"
        dest_copy = self.tmp_dir / "cmd_dest" / job.filename
        dest_copy.parent.mkdir()
        meta_out = self.tmp_dir / "cmd_dest" / "meta.json"

        cfg.storage.command.argv = [
            "python3",
            "-c",
            (
                "import json, shutil, sys; "
                "shutil.copyfile(sys.argv[1], sys.argv[2]); "
                "open(sys.argv[3], 'w').write(json.dumps({'fcpxml': sys.argv[4], 'camera': sys.argv[5]}))"
            ),
            "{file_path}",
            str(dest_copy),
            str(meta_out),
            "{fcpxml_path}",
            "{camera}",
        ]
        res = CommandStorageBackend(cfg).upload(job)
        self.assertEqual(res.backend, "command")
        self.assertEqual(dest_copy.read_bytes(), Path(job.local_path).read_bytes())
        meta = json.loads(meta_out.read_text(encoding="utf-8"))
        self.assertEqual(meta["fcpxml"], job.fcpxml_path)
        self.assertEqual(meta["camera"], "front")

        cfg.storage.command.argv = ["echo", "{nonexistent_var}"]
        with self.assertRaises(ConfigError):
            CommandStorageBackend(cfg).upload(job)

        cfg.storage.command.argv = ["python3", "-c", "import sys; sys.exit(3)"]
        with self.assertRaises(UploadError):
            CommandStorageBackend(cfg).upload(job)


class _RecordingFailingBackend:
    name = "mock_fail"

    def __init__(self, fail_message: str = "network down") -> None:
        self.fail_message = fail_message
        self.observed_sidecar_statuses: list[str | None] = []

    def upload(self, job: JobRecord) -> UploadResult:
        sidecar = json.loads(Path(job.sidecar_path).read_text(encoding="utf-8"))
        self.observed_sidecar_statuses.append(sidecar.get("upload_status"))
        raise UploadError(self.fail_message)


class TestLivecamPipelineAndRetry(unittest.TestCase):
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
        cfg.storage.retry_base_seconds = 1
        cfg.storage.retry_max_seconds = 4
        return cfg

    def test_pipeline_capture_and_upload_success(self) -> None:
        cfg = self._base_config()
        with LivecamPipeline(cfg) as pipeline:
            job = pipeline.capture_and_upload(note="e2e-ok")

        self.assertEqual(job.status, JobStatus.UPLOADED)
        self.assertEqual(job.attempt_count, 1)
        self.assertTrue(Path(job.local_path).exists())
        self.assertTrue(Path(job.sidecar_path).exists())
        dest_mp4 = cfg.storage.local_dir.dest_dir / job.filename
        dest_json = dest_mp4.with_suffix(".json")
        self.assertTrue(dest_mp4.exists())
        self.assertTrue(dest_json.exists())
        self.assertEqual(
            hashlib.sha256(dest_mp4.read_bytes()).hexdigest(),
            job.sha256,
        )
        sidecar = json.loads(Path(job.sidecar_path).read_text(encoding="utf-8"))
        self.assertEqual(sidecar["upload_status"], "uploaded")

    def test_upload_failure_preserves_local_and_never_claims_uploading(self) -> None:
        cfg = self._base_config()
        failing_backend = _RecordingFailingBackend("simulated outage")
        with LivecamPipeline(cfg, storage_override=failing_backend) as pipeline:
            job = pipeline.capture_and_upload(note="keep-safe")

        self.assertEqual(failing_backend.observed_sidecar_statuses, ["captured"])
        self.assertEqual(job.status, JobStatus.PENDING_RETRY)
        self.assertEqual(job.attempt_count, 1)
        self.assertIn("simulated outage", job.last_error or "")
        self.assertIsNotNone(job.next_retry_at)
        self.assertTrue(Path(job.local_path).exists())
        self.assertTrue(Path(job.sidecar_path).exists())

        sidecar = json.loads(Path(job.sidecar_path).read_text(encoding="utf-8"))
        self.assertEqual(sidecar["upload_status"], "pending_retry")
        self.assertIn("simulated outage", sidecar["last_error"])

    def test_retry_recovers_interrupted_uploading_and_part_file(self) -> None:
        cfg = self._base_config()
        with LivecamPipeline(cfg) as pipeline:
            job = pipeline.capture_and_upload(no_upload=True)
            self.assertEqual(job.status, JobStatus.CAPTURED)
            # Simulate mid-upload crash: DB row stuck in "uploading" and stale .part file in dest_dir
            pipeline.queue.mark_uploading(job.id)
            cfg.storage.local_dir.dest_dir.mkdir(parents=True, exist_ok=True)
            stale_part = cfg.storage.local_dir.dest_dir / f"{job.filename}.part.99999.tmp"
            stale_part.write_bytes(b"partial-garbage")

            summary = pipeline.retry_pending()
            self.assertEqual(summary.checked, 1)
            self.assertEqual(summary.succeeded, 1)
            self.assertEqual(summary.failed, 0)

            recovered = pipeline.queue.get_job(job.id)
            assert recovered is not None
            self.assertEqual(recovered.status, JobStatus.UPLOADED)
            self.assertEqual(recovered.attempt_count, 2)

        dest_mp4 = cfg.storage.local_dir.dest_dir / job.filename
        self.assertTrue(dest_mp4.exists())
        self.assertEqual(
            hashlib.sha256(dest_mp4.read_bytes()).hexdigest(),
            job.sha256,
        )

    def test_max_attempts_transitions_to_failed_and_include_failed_recovers(self) -> None:
        cfg = self._base_config()
        cfg.storage.max_attempts = 2
        failing_backend = _RecordingFailingBackend("persistent outage")

        with LivecamPipeline(cfg, storage_override=failing_backend) as fail_pipe:
            job = fail_pipe.capture_and_upload()
            self.assertEqual(job.status, JobStatus.PENDING_RETRY)
            self.assertEqual(job.attempt_count, 1)

            # Force attempt 2 via job_id (bypasses backoff wait) -> transitions to failed
            s1 = fail_pipe.retry_pending(job_id=job.id)
            self.assertEqual(s1.failed, 1)
            after_fail = fail_pipe.queue.get_job(job.id)
            assert after_fail is not None
            self.assertEqual(after_fail.status, JobStatus.FAILED)
            self.assertEqual(after_fail.attempt_count, 2)

        # Now recover using working local_dir backend
        with LivecamPipeline(cfg) as ok_pipe:
            s_skip = ok_pipe.retry_pending(include_failed=False)
            self.assertEqual(s_skip.checked, 0)

            s_recover = ok_pipe.retry_pending(include_failed=True)
            self.assertEqual(s_recover.checked, 1)
            self.assertEqual(s_recover.succeeded, 1)
            final_job = ok_pipe.queue.get_job(job.id)
            assert final_job is not None
            self.assertEqual(final_job.status, JobStatus.UPLOADED)

    def test_delete_local_after_upload_cleans_fcpxml_only_on_success(self) -> None:
        # Failure case with delete_local_after_upload=True must preserve .mp4, .json, and .fcpxml
        cfg_fail = self._base_config()
        cfg_fail.general.delete_local_after_upload = True
        failing_backend = _RecordingFailingBackend("outage")
        with LivecamPipeline(cfg_fail, storage_override=failing_backend) as pipe_fail:
            job_fail = pipe_fail.capture_and_upload(camera="rear")
        self.assertEqual(job_fail.status, JobStatus.PENDING_RETRY)
        self.assertTrue(Path(job_fail.local_path).exists())
        self.assertTrue(Path(job_fail.sidecar_path).exists())
        assert job_fail.fcpxml_path is not None
        self.assertTrue(Path(job_fail.fcpxml_path).exists())

        # Success case with delete_local_after_upload=True cleans local .mp4, .json, and .fcpxml after copy
        cfg_ok = self._base_config()
        cfg_ok.general.delete_local_after_upload = True
        with LivecamPipeline(cfg_ok) as pipe_ok:
            job_ok = pipe_ok.capture_and_upload(camera="front", note="cleanup-ok")
        self.assertEqual(job_ok.status, JobStatus.UPLOADED)
        self.assertFalse(Path(job_ok.local_path).exists())
        self.assertFalse(Path(job_ok.sidecar_path).exists())
        assert job_ok.fcpxml_path is not None
        self.assertFalse(Path(job_ok.fcpxml_path).exists())

        dest_mp4 = cfg_ok.storage.local_dir.dest_dir / job_ok.filename
        dest_fcpxml = dest_mp4.with_suffix(".fcpxml")
        self.assertTrue(dest_mp4.exists())
        self.assertTrue(dest_mp4.with_suffix(".json").exists())
        self.assertTrue(dest_fcpxml.exists())
        self.assertEqual(
            hashlib.sha256(dest_mp4.read_bytes()).hexdigest(),
            job_ok.sha256,
        )


if __name__ == "__main__":
    unittest.main()
