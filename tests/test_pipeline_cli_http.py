from __future__ import annotations

import contextlib
import hashlib
import http.client
import io
import json
import os
import socket
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import patch

from tesla_livecam.cli import main as cli_main
from tesla_livecam.config import load_config, render_default_config
from tesla_livecam.models import JobRecord, UploadResult
from tesla_livecam.errors import UploadError
from tesla_livecam.pipeline import LivecamPipeline
from tesla_livecam.server import LivecamHTTPServer


REPO_ROOT = Path(__file__).resolve().parents[1]


def _get_unused_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _run_cli(args: list[str], env: dict[str, str]) -> tuple[int, str, str]:
    out = io.StringIO()
    err = io.StringIO()
    with patch.dict(os.environ, env, clear=True):
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = cli_main(args)
    return rc, out.getvalue(), err.getvalue()


def _http_request(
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


def _send_chunked_post(
    conn: http.client.HTTPConnection,
    path: str,
    chunks: list[bytes],
    headers: dict[str, str] | None = None,
) -> tuple[int, dict]:
    conn.putrequest("POST", path)
    conn.putheader("Transfer-Encoding", "chunked")
    conn.putheader("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        conn.putheader(k, v)
    conn.endheaders()
    for chunk in chunks:
        if chunk:
            conn.send(f"{len(chunk):x}\r\n".encode("ascii") + chunk + b"\r\n")
    conn.send(b"0\r\n\r\n")
    resp = conn.getresponse()
    raw = resp.read().decode("utf-8")
    return resp.status, json.loads(raw) if raw else {}


class TestCLI(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _base_env(self) -> dict[str, str]:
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
        return env

    def _write_test_config(self, backend: str = "local_dir", http_url: str = "") -> Path:
        cfg_path = self.tmp_dir / "config.toml"
        text = render_default_config()
        text = text.replace('notify = true', 'notify = false')
        text = text.replace('resolution = "1280x720"', 'resolution = "320x240"')
        text = text.replace('fps = 30', 'fps = 10')
        text = text.replace('duration_seconds = 15', 'duration_seconds = 1')
        text = text.replace('recordings_dir = "~/Videos/tesla-livecam"', f'recordings_dir = "{self.tmp_dir / "recordings"}"')
        text = text.replace('state_dir = "~/.local/share/tesla-livecam"', f'state_dir = "{self.tmp_dir / "state"}"')
        text = text.replace('dest_dir = "~/Videos/tesla-livecam-edit"', f'dest_dir = "{self.tmp_dir / "dest"}"')
        text = text.replace('backend = "local_dir"', f'backend = "{backend}"')
        if http_url:
            text = text.replace('url = ""                            # e.g. "http://127.0.0.1:9000/uploads/{filename}"', f'url = "{http_url}"')
        cfg_path.write_text(text, encoding="utf-8")
        return cfg_path

    def test_cli_init_and_force(self) -> None:
        env = self._base_env()
        cfg_path = self.tmp_dir / "init_cfg" / "config.toml"

        rc, stdout, _ = _run_cli(["--config", str(cfg_path), "--json", "init"], env)
        self.assertEqual(rc, 0)
        payload = json.loads(stdout)
        self.assertTrue(payload["created"])
        self.assertTrue(cfg_path.exists())
        self.assertTrue((self.tmp_dir / "recordings").is_dir())
        self.assertTrue((self.tmp_dir / "state").is_dir())

        # Second init without --force must preserve existing config and return created=False
        original_text = cfg_path.read_text(encoding="utf-8")
        custom_marker = "\n# preserve-existing-config-marker\n"
        cfg_path.write_text(original_text + custom_marker, encoding="utf-8")

        rc2, stdout2, _ = _run_cli(["--config", str(cfg_path), "--json", "init"], env)
        self.assertEqual(rc2, 0)
        self.assertFalse(json.loads(stdout2)["created"])
        self.assertIn("# preserve-existing-config-marker", cfg_path.read_text(encoding="utf-8"))

        # With --force overwrites existing config and returns created=True
        rc3, stdout3, _ = _run_cli(["--config", str(cfg_path), "--json", "init", "--force"], env)
        self.assertEqual(rc3, 0)
        self.assertTrue(json.loads(stdout3)["created"])
        self.assertNotIn("# preserve-existing-config-marker", cfg_path.read_text(encoding="utf-8"))

    def test_cli_doctor_json(self) -> None:
        env = self._base_env()
        cfg_path = self._write_test_config()
        rc, stdout, _ = _run_cli(["--config", str(cfg_path), "--json", "doctor"], env)
        self.assertEqual(rc, 0)
        data = json.loads(stdout)
        self.assertTrue(data["passed"])
        names = {c["name"] for c in data["checks"]}
        for required_name in ("config", "ffmpeg", "capture_adapter", "directories", "disk_space", "sbc_readiness", "usb_source", "orphan_temps", "storage_backend"):
            self.assertIn(required_name, names)

    def test_cli_doctor_sbc_mode_radxa_cubie_a7_and_non_finite_clip30_args(self) -> None:
        env = self._base_env()
        # Simulate Radxa Cubie A7 glovebox SBC with NO ffmpeg/ffprobe installed
        usb_mock = self.tmp_dir / "mock_usb"
        (usb_mock / "TeslaCam" / "SavedClips").mkdir(parents=True, exist_ok=True)
        outbox_mock = self.tmp_dir / "sbc_outbox"
        outbox_mock.mkdir(parents=True, exist_ok=True)
        orphan = outbox_mock / ".2026-12-30_00-00-00-front.mp4.part.1234.abcdef12.tmp"
        orphan.write_bytes(b"partial")

        cfg_path = self.tmp_dir / "sbc_config.toml"
        cfg_path.write_text(
            f'[general]\nrecordings_dir = "{self.tmp_dir / "rec"}"\nstate_dir = "{self.tmp_dir / "state"}"\n\n'
            f'[capture]\nadapter = "fixture"\nffmpeg_bin = "/nonexistent/ffmpeg"\nffprobe_bin = "/nonexistent/ffprobe"\n\n'
            f'[clip30]\nusb_root = "{usb_mock}"\nout_dir = "{outbox_mock}"\n\n'
            f'[storage]\nbackend = "local_dir"\n\n[storage.local_dir]\ndest_dir = "{self.tmp_dir / "dest"}"\n',
            encoding="utf-8",
        )
        rc, stdout, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "doctor", "--sbc", "--usb-root", str(usb_mock)],
            env,
        )
        self.assertEqual(rc, 0, stdout)
        data = json.loads(stdout)
        self.assertEqual(data["mode"], "sbc")
        self.assertTrue(data["passed"])
        by_name = {c["name"]: c for c in data["checks"]}
        self.assertEqual(by_name["sbc_readiness"]["status"], "ok")
        self.assertIn("Radxa Cubie A7", by_name["sbc_readiness"]["detail"])
        self.assertNotIn("A7Z", by_name["sbc_readiness"]["detail"])
        self.assertFalse(by_name["ffmpeg"]["required"])
        self.assertEqual(by_name["usb_source"]["status"], "ok")
        self.assertEqual(by_name["orphan_temps"]["status"], "warn")
        # Read-only usb_source check must NEVER write files into mock_usb
        self.assertEqual(list((usb_mock / "TeslaCam" / "SavedClips").iterdir()), [])

        # Explicit --usb-root pointing to a nonexistent dir must fail doctor (exit 1, passed=False) even without --sbc
        rc_bad_usb, out_bad_usb, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "doctor", "--usb-root", str(self.tmp_dir / "no_such_usb")],
            env,
        )
        self.assertEqual(rc_bad_usb, 1, out_bad_usb)
        bad_usb_data = json.loads(out_bad_usb)
        self.assertFalse(bad_usb_data["passed"])
        usb_chk = {c["name"]: c for c in bad_usb_data["checks"]}["usb_source"]
        self.assertEqual(usb_chk["status"], "fail")
        self.assertTrue(usb_chk["required"])

        # Non-finite float CLI args in clip30 must exit 2 cleanly
        rc_nan, out_nan, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "clip30", "--usb-root", str(usb_mock), "--duration", "nan"],
            env,
        )
        self.assertEqual(rc_nan, 2, out_nan)
        rc_inf, out_inf, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "clip30", "--usb-root", str(usb_mock), "--post-pad", "inf"],
            env,
        )
        self.assertEqual(rc_inf, 2, out_inf)

    def test_cli_capture_success_and_status_json(self) -> None:
        env = self._base_env()
        cfg_path = self._write_test_config()
        rc, stdout, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "capture", "--duration", "1", "--note", "cli-ok"],
            env,
        )
        self.assertEqual(rc, 0)
        data = json.loads(stdout)
        self.assertTrue(data["capture_ok"])
        self.assertTrue(data["upload_ok"])
        job = data["job"]
        self.assertEqual(job["status"], "uploaded")

        dest_mp4 = self.tmp_dir / "dest" / job["filename"]
        dest_json = dest_mp4.with_suffix(".json")
        self.assertTrue(dest_mp4.exists())
        self.assertTrue(dest_json.exists())
        self.assertEqual(
            hashlib.sha256(dest_mp4.read_bytes()).hexdigest(),
            job["sha256"],
        )

        rc_status, status_out, _ = _run_cli(["--config", str(cfg_path), "--json", "status"], env)
        self.assertEqual(rc_status, 0)
        status_data = json.loads(status_out)
        self.assertEqual(status_data["counts"].get("uploaded"), 1)
        self.assertEqual(status_data["jobs"][0]["id"], job["id"])

    def test_cli_capture_upload_failure_exit_4_then_retry_exit_0(self) -> None:
        env = self._base_env()
        dead_port = _get_unused_port()
        cfg_path = self._write_test_config(
            backend="http",
            http_url=f"http://127.0.0.1:{dead_port}/uploads/{{filename}}",
        )
        rc, stdout, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "capture", "--duration", "1"],
            env,
        )
        self.assertEqual(rc, 4)
        cap_data = json.loads(stdout)
        self.assertTrue(cap_data["capture_ok"])
        self.assertFalse(cap_data["upload_ok"])
        job = cap_data["job"]
        self.assertEqual(job["status"], "pending_retry")
        self.assertTrue(Path(job["local_path"]).exists())
        self.assertTrue(Path(job["sidecar_path"]).exists())

        # Switch config to working local_dir and retry by job id
        self._write_test_config(backend="local_dir")

        rc_retry, retry_out, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "retry", "--id", job["id"]],
            env,
        )
        self.assertEqual(rc_retry, 0)
        retry_data = json.loads(retry_out)
        self.assertEqual(retry_data["succeeded"], 1)
        self.assertEqual(retry_data["failed"], 0)

        dest_mp4 = self.tmp_dir / "dest" / job["filename"]
        self.assertTrue(dest_mp4.exists())
        self.assertEqual(
            hashlib.sha256(dest_mp4.read_bytes()).hexdigest(),
            job["sha256"],
        )

    def test_cli_retry_missing_id_exit_1_and_invalid_args_exit_2(self) -> None:
        env = self._base_env()
        cfg_path = self._write_test_config()

        rc_missing, out_missing, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "retry", "--id", "does-not-exist"],
            env,
        )
        self.assertEqual(rc_missing, 1)
        self.assertEqual(json.loads(out_missing)["exit_code"], 1)

        rc_bad_dur, _, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "capture", "--duration", "0"],
            env,
        )
        self.assertEqual(rc_bad_dur, 2)

        rc_bad_adapter, _, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "capture", "--adapter", "invalid-adapter"],
            env,
        )
        self.assertEqual(rc_bad_adapter, 2)

        rc_bad_cam, _, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "capture", "--camera", "../bad"],
            env,
        )
        self.assertEqual(rc_bad_cam, 2)

    def test_cli_capture_camera_front_success(self) -> None:
        env = self._base_env()
        cfg_path = self._write_test_config()
        rc, stdout, _ = _run_cli(
            ["--config", str(cfg_path), "--json", "capture", "--duration", "1", "--camera", "front"],
            env,
        )
        self.assertEqual(rc, 0)
        data = json.loads(stdout)
        self.assertTrue(data["capture_ok"])
        self.assertTrue(data["upload_ok"])
        self.assertEqual(data["job"]["camera"], "front")
        self.assertIsNotNone(data["job"]["fcpxml_path"])
        self.assertTrue(Path(data["job"]["fcpxml_path"]).exists())


class _AlwaysFailStorage:
    name = "always_fail"

    def upload(self, job: JobRecord) -> UploadResult:
        raise UploadError("remote endpoint unavailable")


class TestLivecamHTTPServer(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _make_config(self, auth_token: str = "secret-token"):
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
        cfg.server.host = "127.0.0.1"
        cfg.server.port = 0  # Ephemeral port
        cfg.server.auth_token = auth_token
        cfg.server.retry_interval_seconds = 0
        return cfg

    def test_http_server_health_auth_trigger_retry_jobs_and_clean_shutdown(self) -> None:
        cfg = self._make_config(auth_token="secret-token")
        pipeline = LivecamPipeline(cfg)
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        base_url = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            # GET /health
            status, health = _http_request(f"{base_url}/health")
            self.assertEqual(status, 200)
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["capture_adapter"], "fixture")
            self.assertEqual(health["storage_backend"], "local_dir")
            self.assertTrue(health["auth_required"])

            # Auth 401 when missing or invalid token
            st_no_auth, _ = _http_request(f"{base_url}/trigger", method="POST", body=b"{}")
            self.assertEqual(st_no_auth, 401)
            st_bad_auth, _ = _http_request(
                f"{base_url}/retry",
                method="POST",
                body=b"{}",
                headers={"Authorization": "Bearer wrong"},
            )
            self.assertEqual(st_bad_auth, 401)

            auth_bearer = {"Authorization": "Bearer secret-token"}
            auth_header = {"X-Tesla-Livecam-Token": "secret-token"}

            # POST /trigger -> 201 on capture & upload success
            st_trig, trig_data = _http_request(
                f"{base_url}/trigger",
                method="POST",
                body=json.dumps({"duration": 1, "note": "http-trigger"}).encode("utf-8"),
                headers=auth_bearer,
            )
            self.assertEqual(st_trig, 201)
            self.assertTrue(trig_data["capture_ok"])
            self.assertTrue(trig_data["upload_ok"])
            job_id = trig_data["job"]["id"]
            dest_mp4 = cfg.storage.local_dir.dest_dir / trig_data["job"]["filename"]
            self.assertTrue(dest_mp4.exists())
            self.assertEqual(
                hashlib.sha256(dest_mp4.read_bytes()).hexdigest(),
                trig_data["job"]["sha256"],
            )

            # POST /trigger -> 400 on bad duration
            st_bad_dur, _ = _http_request(
                f"{base_url}/trigger",
                method="POST",
                body=json.dumps({"duration": 0}).encode("utf-8"),
                headers=auth_header,
            )
            self.assertEqual(st_bad_dur, 400)

            # POST /trigger -> 413 on >64 KiB body
            oversized = b"{" + b" " * 65537 + b"}"
            st_413, _ = _http_request(
                f"{base_url}/trigger",
                method="POST",
                body=oversized,
                headers=auth_bearer,
            )
            self.assertEqual(st_413, 413)

            # GET /jobs and GET /jobs/{id}
            st_jobs, jobs_data = _http_request(f"{base_url}/jobs?status=uploaded&limit=10")
            self.assertEqual(st_jobs, 200)
            self.assertEqual(len(jobs_data["jobs"]), 1)
            self.assertEqual(jobs_data["jobs"][0]["id"], job_id)

            st_bad_filter, _ = _http_request(f"{base_url}/jobs?status=not_a_status")
            self.assertEqual(st_bad_filter, 400)

            st_job_one, job_one = _http_request(f"{base_url}/jobs/{job_id}")
            self.assertEqual(st_job_one, 200)
            self.assertEqual(job_one["job"]["id"], job_id)

            st_job_missing, _ = _http_request(f"{base_url}/jobs/missing-id")
            self.assertEqual(st_job_missing, 404)

            # POST /retry
            st_retry_missing, _ = _http_request(
                f"{base_url}/retry",
                method="POST",
                body=json.dumps({"job_id": "missing-id"}).encode("utf-8"),
                headers=auth_header,
            )
            self.assertEqual(st_retry_missing, 404)

            st_retry_ok, retry_data = _http_request(
                f"{base_url}/retry",
                method="POST",
                body=b"{}",
                headers=auth_header,
            )
            self.assertEqual(st_retry_ok, 200)
            self.assertIn("checked", retry_data)
        finally:
            server.shutdown()
            server.close()
            pipeline.close()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())

    def test_http_server_trigger_returns_202_on_upload_failure(self) -> None:
        cfg = self._make_config(auth_token="")
        pipeline = LivecamPipeline(cfg, storage_override=_AlwaysFailStorage())
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            st, data = _http_request(
                f"http://127.0.0.1:{port}/trigger",
                method="POST",
                body=json.dumps({"duration": 1}).encode("utf-8"),
            )
            self.assertEqual(st, 202)
            self.assertTrue(data["capture_ok"])
            self.assertFalse(data["upload_ok"])
            self.assertEqual(data["job"]["status"], "pending_retry")
        finally:
            server.shutdown()
            server.close()
            pipeline.close()
            thread.join(timeout=5)

    def test_http_server_keepalive_after_413_and_chunked_encoding(self) -> None:
        cfg = self._make_config(auth_token="secret-token")
        pipeline = LivecamPipeline(cfg)
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            auth_headers = {
                "Authorization": "Bearer secret-token",
                "Content-Type": "application/json",
                "Connection": "keep-alive",
            }
            # 1) 413 Payload Too Large followed immediately by GET /health on the same HTTPConnection
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
            try:
                oversized = b"{" + b" " * 65537 + b"}"
                conn.request("POST", "/trigger", body=oversized, headers=auth_headers)
                r_413 = conn.getresponse()
                r_413.read()
                self.assertEqual(r_413.status, 413)

                conn.request("GET", "/health")
                r_health = conn.getresponse()
                health_body = json.loads(r_health.read().decode("utf-8"))
                self.assertEqual(r_health.status, 200)
                self.assertEqual(health_body["status"], "ok")
            finally:
                conn.close()

            # 2) Valid Transfer-Encoding: chunked POST /trigger parses payload (not empty {})
            conn_chunked = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
            try:
                st_chunk, data_chunk = _send_chunked_post(
                    conn_chunked,
                    "/trigger",
                    [b'{"duration": 1, ', b'"note": "chunked"}'],
                    headers={"Authorization": "Bearer secret-token"},
                )
                self.assertEqual(st_chunk, 201)
                self.assertTrue(data_chunk["capture_ok"])
                self.assertTrue(data_chunk["upload_ok"])
                self.assertEqual(data_chunk["job"]["note"], "chunked")
            finally:
                conn_chunked.close()

            # 3) Oversized Transfer-Encoding: chunked POST /trigger -> 413 cleanly
            conn_chunk_big = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
            try:
                st_big, _ = _send_chunked_post(
                    conn_chunk_big,
                    "/trigger",
                    [b"{", b" " * 70000, b"}"],
                    headers={"Authorization": "Bearer secret-token"},
                )
                self.assertEqual(st_big, 413)
            finally:
                conn_chunk_big.close()
        finally:
            server.shutdown()
            server.close()
            pipeline.close()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())

    def test_web_ui_manifest_readiness_trigger_camera_and_range_media_streaming(self) -> None:
        cfg = self._make_config(auth_token="secret-token")
        pipeline = LivecamPipeline(cfg)
        server = LivecamHTTPServer(cfg, pipeline=pipeline)
        port = server.server_address[1]
        base_url = f"http://127.0.0.1:{port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            # 1) GET / -> 200 HTML with manifest link & controls
            with urllib.request.urlopen(f"{base_url}/", timeout=15) as resp:
                self.assertEqual(resp.status, 200)
                self.assertIn("text/html", resp.headers.get("Content-Type", ""))
                self.assertEqual(resp.headers.get("Cache-Control"), "no-store")
                self.assertEqual(resp.headers.get("Referrer-Policy"), "no-referrer")
                html_text = resp.read().decode("utf-8")
            self.assertIn('<link rel="manifest" href="/manifest.webmanifest">', html_text)
            self.assertIn("/trigger", html_text)
            self.assertIn("/readiness", html_text)
            self.assertIn("left_pillar", html_text)

            # 2) GET /manifest.webmanifest -> 200 valid manifest JSON
            with urllib.request.urlopen(f"{base_url}/manifest.webmanifest", timeout=15) as resp:
                self.assertEqual(resp.status, 200)
                self.assertIn("application/manifest+json", resp.headers.get("Content-Type", ""))
                manifest = json.loads(resp.read().decode("utf-8"))
            self.assertEqual(manifest["name"], "Tesla Live-Cam Studio")
            self.assertEqual(manifest["start_url"], "/")
            self.assertEqual(manifest["display"], "standalone")

            # 3) GET /readiness -> ready=False on fixture adapter with actionable issue
            st_ready, readiness = _http_request(f"{base_url}/readiness")
            self.assertEqual(st_ready, 200)
            self.assertFalse(readiness["ready"])
            self.assertGreaterEqual(len(readiness["issues"]), 1)
            self.assertEqual(readiness["adapter"], "fixture")

            # 4) POST /trigger with valid camera and invalid camera
            auth_bearer = {"Authorization": "Bearer secret-token"}
            st_bad_cam, _ = _http_request(
                f"{base_url}/trigger",
                method="POST",
                body=json.dumps({"duration": 1, "camera": "../escape"}).encode("utf-8"),
                headers=auth_bearer,
            )
            self.assertEqual(st_bad_cam, 400)

            st_trig, trig = _http_request(
                f"{base_url}/trigger",
                method="POST",
                body=json.dumps({"duration": 1, "camera": "front", "note": "ui-cam"}).encode("utf-8"),
                headers=auth_bearer,
            )
            self.assertEqual(st_trig, 201)
            job_id = trig["job"]["id"]
            self.assertEqual(trig["job"]["camera"], "front")
            mp4_bytes = Path(trig["job"]["local_path"]).read_bytes()
            total_len = len(mp4_bytes)
            self.assertGreater(total_len, 200)

            # 5) Auth runs BEFORE DB/filesystem lookup on /media/<id> (missing ID without token -> 401, not 404)
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
            try:
                conn.request("GET", "/media/nonexistent-id")
                r_unauth_missing = conn.getresponse()
                r_unauth_missing.read()
                self.assertEqual(r_unauth_missing.status, 401)
            finally:
                conn.close()

            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
            try:
                conn.request("GET", f"/media/{job_id}?token=wrong")
                r_bad_q = conn.getresponse()
                r_bad_q.read()
                self.assertEqual(r_bad_q.status, 401)
            finally:
                conn.close()

            # 6) Full GET /media/<job_id> via ?token=... and HEAD /media/<job_id> via Authorization: Bearer
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
            try:
                conn.request("GET", f"/media/{job_id}?token=secret-token")
                r_full = conn.getresponse()
                body_full = r_full.read()
                self.assertEqual(r_full.status, 200)
                self.assertEqual(r_full.getheader("Content-Type"), "video/mp4")
                self.assertEqual(r_full.getheader("Accept-Ranges"), "bytes")
                self.assertEqual(int(r_full.getheader("Content-Length") or "0"), total_len)
                self.assertEqual(body_full, mp4_bytes)

                conn.request("HEAD", f"/media/{job_id}", headers=auth_bearer)
                r_head = conn.getresponse()
                body_head = r_head.read()
                self.assertEqual(r_head.status, 200)
                self.assertEqual(int(r_head.getheader("Content-Length") or "0"), total_len)
                self.assertEqual(body_head, b"")

                conn.request("HEAD", "/health")
                r_head_h = conn.getresponse()
                self.assertEqual(r_head_h.status, 200)
                self.assertEqual(r_head_h.read(), b"")

                conn.request("HEAD", "/does-not-exist")
                r_head_404 = conn.getresponse()
                r_head_404.read()
                self.assertEqual(r_head_404.status, 404)

                # 7) Range: bytes=0-99 -> 206 Partial Content
                conn.request("GET", f"/media/{job_id}", headers={**auth_bearer, "Range": "bytes=0-99"})
                r_p1 = conn.getresponse()
                b_p1 = r_p1.read()
                self.assertEqual(r_p1.status, 206)
                self.assertEqual(r_p1.getheader("Content-Range"), f"bytes 0-99/{total_len}")
                self.assertEqual(int(r_p1.getheader("Content-Length") or "0"), 100)
                self.assertEqual(b_p1, mp4_bytes[:100])

                # 8) Suffix Range: bytes=-64 -> 206 Partial Content
                conn.request("GET", f"/media/{job_id}", headers={**auth_bearer, "Range": "bytes=-64"})
                r_p2 = conn.getresponse()
                b_p2 = r_p2.read()
                self.assertEqual(r_p2.status, 206)
                self.assertEqual(
                    r_p2.getheader("Content-Range"),
                    f"bytes {total_len - 64}-{total_len - 1}/{total_len}",
                )
                self.assertEqual(b_p2, mp4_bytes[-64:])

                # 9) Invalid / malformed Range headers -> 416 Range Not Satisfiable
                for bad_range in (
                    "bytes=10-5",
                    "bytes=abc-def",
                    "bytes=-",
                    "bytes=0-1,2-3",
                    "items=0-10",
                    f"bytes={total_len + 100}-",
                ):
                    with self.subTest(bad_range=bad_range):
                        conn.request(
                            "GET",
                            f"/media/{job_id}",
                            headers={**auth_bearer, "Range": bad_range},
                        )
                        r_416 = conn.getresponse()
                        r_416.read()
                        self.assertEqual(r_416.status, 416)
                        self.assertEqual(r_416.getheader("Content-Range"), f"bytes */{total_len}")
            finally:
                conn.close()

            # 10) Path traversal / outside recordings_dir & state_dir -> 403 Forbidden
            outside_mp4 = self.tmp_dir / "outside" / "escape.mp4"
            outside_mp4.parent.mkdir(parents=True, exist_ok=True)
            outside_mp4.write_bytes(b"outside-mp4")
            with pipeline.queue._begin_immediate() as db_conn:  # noqa: SLF001
                db_conn.execute(
                    "UPDATE jobs SET local_path = ? WHERE id = ?",
                    (str(outside_mp4), job_id),
                )
            conn_out = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
            try:
                conn_out.request("GET", f"/media/{job_id}", headers=auth_bearer)
                r_403 = conn_out.getresponse()
                r_403.read()
                self.assertEqual(r_403.status, 403)
            finally:
                conn_out.close()
        finally:
            server.shutdown()
            server.close()
            pipeline.close()
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())


class TestDocsAndTemplates(unittest.TestCase):
    def test_docs_and_contrib_templates_exist_and_cover_2026_model_y_setup(self) -> None:
        required_files = [
            REPO_ROOT / "README.md",
            REPO_ROOT / "docs" / "SETUP.md",
            REPO_ROOT / "contrib" / "tesla-livecam.desktop",
            REPO_ROOT / "contrib" / "tesla-livecam.service",
            REPO_ROOT / "contrib" / "tesla-livecam-retry.service",
            REPO_ROOT / "contrib" / "tesla-livecam-retry.timer",
        ]
        for path in required_files:
            with self.subTest(path=str(path)):
                self.assertTrue(path.is_file(), f"Missing deliverable: {path}")
                self.assertGreater(path.stat().st_size, 0)

        combined_docs = (
            (REPO_ROOT / "README.md").read_text(encoding="utf-8")
            + "\n"
            + (REPO_ROOT / "docs" / "SETUP.md").read_text(encoding="utf-8")
        ).lower()

        for keyword in (
            "2026 model y",
            "sentry mode",
            "live camera",
            "adb",
            "local_dir",
            "gdrive",
            "http",
            "doctor",
            "serve",
        ):
            with self.subTest(keyword=keyword):
                self.assertIn(keyword, combined_docs)

        desktop_text = (REPO_ROOT / "contrib" / "tesla-livecam.desktop").read_text(encoding="utf-8")
        self.assertIn("tesla-livecam capture", desktop_text)

        svc_text = (REPO_ROOT / "contrib" / "tesla-livecam.service").read_text(encoding="utf-8")
        self.assertIn("tesla-livecam serve", svc_text)

        retry_svc = (REPO_ROOT / "contrib" / "tesla-livecam-retry.service").read_text(encoding="utf-8")
        self.assertIn("tesla-livecam retry", retry_svc)

        retry_timer = (REPO_ROOT / "contrib" / "tesla-livecam-retry.timer").read_text(encoding="utf-8")
        self.assertIn("[Timer]", retry_timer)


if __name__ == "__main__":
    unittest.main()
