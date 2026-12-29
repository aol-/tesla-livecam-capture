from __future__ import annotations

import json
import os
import stat
import tempfile
import threading
import unittest
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from tesla_livecam.config import load_config
from tesla_livecam.doctor import evaluate_prerequisites
from tesla_livecam.notify import dispatch_alert, send_webhook
from tesla_livecam.reminders import check_and_notify_prerequisites


class _MockWebhookHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length) if length > 0 else b""
        state = self.server.mock_state  # type: ignore[attr-defined]
        state["requests"].append(
            {
                "path": self.path,
                "content_type": self.headers.get("Content-Type"),
                "user_agent": self.headers.get("User-Agent"),
                "body": json.loads(body.decode("utf-8")) if body else {},
            }
        )
        status = int(state.get("status_code", 204))
        resp = b"" if status == 204 else b'{"ok":true}'
        self.send_response(status)
        if resp:
            self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(resp)))
        self.end_headers()
        if resp:
            self.wfile.write(resp)


class TestPrerequisitesAndReminders(unittest.TestCase):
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
        return cfg

    def test_evaluate_prerequisites_flags_fixture_missing_adb_and_gdrive(self) -> None:
        # 1) Default fixture adapter is flagged as synthetic demo mode
        cfg_fixture = self._base_config()
        issues_fixture = evaluate_prerequisites(cfg_fixture)
        self.assertTrue(any("fixture" in issue.lower() for issue in issues_fixture))

        # 2) Missing adb binary is flagged
        cfg_adb = self._base_config()
        cfg_adb.capture.adapter = "adb"
        cfg_adb.capture.adb.adb_bin = "definitely-missing-adb-xyz"
        issues_adb = evaluate_prerequisites(cfg_adb)
        self.assertTrue(any("capture_adapter" in issue for issue in issues_adb))

        # 3) Unauthenticated / missing gdrive backend is flagged
        cfg_gdrive = self._base_config()
        cfg_gdrive.capture.adapter = "stream"
        cfg_gdrive.capture.stream.url = "rtsp://127.0.0.1:8554/live"
        cfg_gdrive.storage.backend = "gdrive"
        cfg_gdrive.storage.gdrive.gdrive_bin = "definitely-missing-gdrive-xyz"
        issues_gdrive = evaluate_prerequisites(cfg_gdrive)
        self.assertTrue(any("storage_backend" in issue for issue in issues_gdrive))

        # 4) Mock gdrive failing auth status is also flagged
        mock_gdrive = self.tmp_dir / "mock_gdrive"
        mock_gdrive.write_text(
            "#!/usr/bin/env python3\nimport sys\nprint('not logged in')\nsys.exit(1)\n",
            encoding="utf-8",
        )
        mock_gdrive.chmod(mock_gdrive.stat().st_mode | stat.S_IXUSR)
        cfg_gdrive.storage.gdrive.gdrive_bin = str(mock_gdrive)
        issues_gdrive_auth = evaluate_prerequisites(cfg_gdrive)
        self.assertTrue(any("storage_backend" in issue for issue in issues_gdrive_auth))

        # 5) Ready non-fixture adapter + writable local_dir yields empty list
        cfg_ready = self._base_config()
        cfg_ready.capture.adapter = "stream"
        cfg_ready.capture.stream.url = "rtsp://127.0.0.1:8554/live"
        self.assertEqual(evaluate_prerequisites(cfg_ready), [])

    def test_send_webhook_and_dispatch_alert_with_mock_server(self) -> None:
        self.assertFalse(send_webhook("", "Title", "Body"))

        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockWebhookHandler)
        server.mock_state = {"requests": [], "status_code": 204}  # type: ignore[attr-defined]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            hook_url = f"http://127.0.0.1:{port}/webhook"

            ok = send_webhook(hook_url, "Alert Title", "Line 1\nLine 2")
            self.assertTrue(ok)
            reqs = server.mock_state["requests"]  # type: ignore[attr-defined]
            self.assertEqual(len(reqs), 1)
            self.assertEqual(reqs[0]["content_type"], "application/json")
            self.assertTrue((reqs[0]["user_agent"] or "").startswith("tesla-livecam/"))
            self.assertEqual(reqs[0]["body"]["username"], "tesla-livecam")
            self.assertIn("Alert Title", reqs[0]["body"]["content"])
            self.assertIn("Alert Title", reqs[0]["body"]["text"])

            # Non-2xx returns False without raising
            server.mock_state["status_code"] = 500  # type: ignore[attr-defined]
            self.assertFalse(send_webhook(hook_url, "Fail", "Body"))

            # dispatch_alert integrates notify + webhook
            server.mock_state["status_code"] = 200  # type: ignore[attr-defined]
            cfg = self._base_config()
            cfg.general.notify = True
            cfg.general.webhook_url = hook_url
            with patch("tesla_livecam.notify.send_notification", return_value=True) as mock_notify:
                res = dispatch_alert(cfg, "Ready", "Done", urgency="normal")
            self.assertEqual(res, {"notify": True, "webhook": True})
            mock_notify.assert_called_once()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)

        # Closed server / unreachable endpoint returns False safely without raising
        self.assertFalse(send_webhook(f"http://127.0.0.1:{port}/webhook", "Down", "Body"))

    def test_check_and_notify_prerequisites_daily_throttle_and_cleared_confirmation(self) -> None:
        server = ThreadingHTTPServer(("127.0.0.1", 0), _MockWebhookHandler)
        server.mock_state = {"requests": [], "status_code": 204}  # type: ignore[attr-defined]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            cfg = self._base_config()
            cfg.general.notify = False
            cfg.general.webhook_url = f"http://127.0.0.1:{port}/hook"

            state_file = cfg.general.state_dir / "prereq_reminders.json"
            t0 = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
            pending_items = ["capture_adapter: ADB device not authorized"]

            # 1) First pending -> emits reminder & persists prereq_reminders.json
            out1 = check_and_notify_prerequisites(cfg, now=t0, evaluator=lambda _: list(pending_items))
            self.assertEqual(out1.state, "pending")
            self.assertEqual(out1.action, "reminded")
            self.assertTrue(out1.notified)
            self.assertEqual(out1.pending_items, pending_items)
            self.assertTrue(state_file.is_file())
            self.assertEqual(len(server.mock_state["requests"]), 1)  # type: ignore[attr-defined]
            self.assertIn("Setup Required", server.mock_state["requests"][0]["body"]["content"])  # type: ignore[attr-defined]

            # 2) Second check <24h later -> throttled
            out2 = check_and_notify_prerequisites(
                cfg,
                now=t0 + timedelta(hours=23, minutes=59),
                evaluator=lambda _: list(pending_items),
            )
            self.assertEqual(out2.state, "pending")
            self.assertEqual(out2.action, "throttled")
            self.assertFalse(out2.notified)
            self.assertEqual(len(server.mock_state["requests"]), 1)  # type: ignore[attr-defined]

            # 3) Check >=24h later -> emits reminder again
            t1 = t0 + timedelta(hours=24)
            out3 = check_and_notify_prerequisites(cfg, now=t1, evaluator=lambda _: list(pending_items))
            self.assertEqual(out3.state, "pending")
            self.assertEqual(out3.action, "reminded")
            self.assertTrue(out3.notified)
            self.assertEqual(len(server.mock_state["requests"]), 2)  # type: ignore[attr-defined]

            # 4) Transition pending -> ready emits one-time cleared confirmation
            t2 = t1 + timedelta(minutes=15)
            out4 = check_and_notify_prerequisites(cfg, now=t2, evaluator=lambda _: [])
            self.assertEqual(out4.state, "ready")
            self.assertEqual(out4.action, "cleared_confirmed")
            self.assertTrue(out4.notified)
            self.assertEqual(out4.pending_items, [])
            self.assertEqual(len(server.mock_state["requests"]), 3)  # type: ignore[attr-defined]
            self.assertIn("Ready", server.mock_state["requests"][2]["body"]["content"])  # type: ignore[attr-defined]

            persisted = json.loads(state_file.read_text(encoding="utf-8"))
            self.assertEqual(persisted["state"], "ready")
            self.assertIsNotNone(persisted["cleared_notified_at"])

            # 5) Subsequent ready checks emit nothing
            out5 = check_and_notify_prerequisites(
                cfg,
                now=t2 + timedelta(days=2),
                evaluator=lambda _: [],
            )
            self.assertEqual(out5.state, "ready")
            self.assertEqual(out5.action, "ready_noop")
            self.assertFalse(out5.notified)
            self.assertEqual(len(server.mock_state["requests"]), 3)  # type: ignore[attr-defined]

            # 6) Corrupt state file recovers cleanly; disabled channels yield suppressed_disabled
            state_file.write_text("{not-valid-json", encoding="utf-8")
            cfg.general.notify = False
            cfg.general.webhook_url = ""
            out6 = check_and_notify_prerequisites(
                cfg,
                now=t2 + timedelta(days=3),
                evaluator=lambda _: ["fixture mode active"],
            )
            self.assertEqual(out6.state, "pending")
            self.assertEqual(out6.action, "suppressed_disabled")
            self.assertFalse(out6.notified)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
