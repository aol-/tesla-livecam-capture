from __future__ import annotations

import os
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from tesla_livecam.config import (
    default_config_path,
    load_config,
    render_default_config,
)
from tesla_livecam.errors import ConfigError, QueueError
from tesla_livecam.models import (
    CAMERA_ANGLE_PRESETS,
    CaptureResult,
    JobStatus,
    MediaInfo,
    UploadResult,
    normalize_camera_name,
)
from tesla_livecam.queue import JobQueue, flock_guard


def _make_capture_result(tmp_dir: Path, name: str = "2026-12-29_18-45-00_model-y_livecam.mp4") -> CaptureResult:
    mp4 = tmp_dir / name
    sidecar = mp4.with_suffix(".json")
    mp4.write_bytes(b"fake-mp4-data")
    sidecar.write_text('{"upload_status": "captured"}', encoding="utf-8")
    return CaptureResult(
        media_path=mp4,
        sidecar_path=sidecar,
        media_info=MediaInfo(
            path=mp4,
            size_bytes=mp4.stat().st_size,
            sha256="a" * 64,
            duration_seconds=5.0,
            width=1280,
            height=720,
            codec="h264",
            fps=30.0,
            nb_frames=150,
        ),
        adapter="fixture",
        source_detail="testsrc2",
        vehicle="2026 Model Y",
        created_at="2026-12-29T18:45:00Z",
        note="unit-test",
    )


class TestConfig(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _clean_env(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith("TESLA_LIVECAM_")
        }
        env["HOME"] = str(self.tmp_dir / "home")
        env["XDG_CONFIG_HOME"] = str(self.tmp_dir / "xdg_config")
        if extra:
            env.update(extra)
        return env

    def test_load_defaults_when_no_config_file_exists(self) -> None:
        with patch.dict(os.environ, self._clean_env(), clear=True):
            cfg = load_config()
        self.assertEqual(cfg.general.vehicle, "2026 Model Y")
        self.assertEqual(cfg.general.vehicle_slug, "model-y")
        self.assertFalse(cfg.general.delete_local_after_upload)
        self.assertEqual(cfg.capture.adapter, "fixture")
        self.assertEqual(cfg.capture.adb.method, "pull")
        self.assertFalse(cfg.capture.adb.launch_tesla_app)
        self.assertTrue(cfg.capture.keep_audio)
        self.assertTrue(cfg.storage.generate_fcpxml)
        self.assertEqual(cfg.general.webhook_url, "")
        self.assertEqual(cfg.storage.backend, "local_dir")
        self.assertFalse(cfg.config_file_exists)
        self.assertTrue(str(cfg.general.recordings_dir).startswith(str(self.tmp_dir / "home")))

    def test_default_config_path_respects_xdg(self) -> None:
        with patch.dict(os.environ, self._clean_env(), clear=True):
            self.assertEqual(
                default_config_path(),
                self.tmp_dir / "xdg_config" / "tesla-livecam" / "config.toml",
            )
        env_no_xdg = self._clean_env()
        env_no_xdg.pop("XDG_CONFIG_HOME", None)
        with patch.dict(os.environ, env_no_xdg, clear=True):
            self.assertEqual(
                default_config_path(),
                self.tmp_dir / "home" / ".config" / "tesla-livecam" / "config.toml",
            )

    def test_render_and_load_toml_file(self) -> None:
        toml_text = render_default_config()
        self.assertIn('[general]', toml_text)
        self.assertIn('[capture.adb]', toml_text)
        self.assertIn('[storage.http]', toml_text)

        custom_path = self.tmp_dir / "custom.toml"
        custom_path.write_text(
            toml_text.replace('vehicle = "2026 Model Y"', 'vehicle = "Model Y Test"')
            .replace('duration_seconds = 15', 'duration_seconds = 42', 1)
            .replace('port = 8787', 'port = 9191'),
            encoding="utf-8",
        )
        with patch.dict(os.environ, self._clean_env(), clear=True):
            cfg = load_config(custom_path)
        self.assertTrue(cfg.config_file_exists)
        self.assertEqual(cfg.config_file_path, custom_path)
        self.assertEqual(cfg.general.vehicle, "Model Y Test")
        self.assertEqual(cfg.capture.duration_seconds, 42)
        self.assertEqual(cfg.server.port, 9191)

    def test_missing_explicit_or_env_config_raises_config_error(self) -> None:
        missing = self.tmp_dir / "does-not-exist.toml"
        with patch.dict(os.environ, self._clean_env(), clear=True):
            with self.assertRaises(ConfigError):
                load_config(missing)

        with patch.dict(
            os.environ,
            self._clean_env({"TESLA_LIVECAM_CONFIG": str(missing)}),
            clear=True,
        ):
            with self.assertRaises(ConfigError):
                load_config()

    def test_env_overrides_win_over_toml(self) -> None:
        cfg_path = self.tmp_dir / "config.toml"
        cfg_path.write_text(render_default_config(), encoding="utf-8")
        overrides = {
            "TESLA_LIVECAM_RECORDINGS_DIR": "~/custom-rec",
            "TESLA_LIVECAM_STATE_DIR": "~/custom-state",
            "TESLA_LIVECAM_CAPTURE_ADAPTER": "stream",
            "TESLA_LIVECAM_CAPTURE_DURATION": "25",
            "TESLA_LIVECAM_STREAM_URL": "rtsp://127.0.0.1:8554/live",
            "TESLA_LIVECAM_STORAGE_BACKEND": "http",
            "TESLA_LIVECAM_LOCAL_DEST_DIR": "~/custom-dest",
            "TESLA_LIVECAM_GDRIVE_FOLDER_ID": "folder-123",
            "TESLA_LIVECAM_HTTP_UPLOAD_URL": "http://127.0.0.1:9000/up/{filename}",
            "TESLA_LIVECAM_HTTP_TOKEN": "http-secret",
            "TESLA_LIVECAM_SERVER_HOST": "0.0.0.0",
            "TESLA_LIVECAM_SERVER_PORT": "9876",
            "TESLA_LIVECAM_SERVER_TOKEN": "srv-secret",
            "TESLA_LIVECAM_WEBHOOK_URL": "https://discord.com/api/webhooks/123/abc",
        }
        with patch.dict(os.environ, self._clean_env(overrides), clear=True):
            cfg = load_config(cfg_path)
        self.assertEqual(cfg.general.recordings_dir, self.tmp_dir / "home" / "custom-rec")
        self.assertEqual(cfg.general.state_dir, self.tmp_dir / "home" / "custom-state")
        self.assertEqual(cfg.capture.adapter, "stream")
        self.assertEqual(cfg.capture.duration_seconds, 25)
        self.assertEqual(cfg.capture.stream.url, "rtsp://127.0.0.1:8554/live")
        self.assertEqual(cfg.storage.backend, "http")
        self.assertEqual(cfg.storage.local_dir.dest_dir, self.tmp_dir / "home" / "custom-dest")
        self.assertEqual(cfg.storage.gdrive.folder_id, "folder-123")
        self.assertEqual(cfg.storage.http.url, "http://127.0.0.1:9000/up/{filename}")
        self.assertEqual(cfg.storage.http.bearer_token, "http-secret")
        self.assertEqual(cfg.server.host, "0.0.0.0")
        self.assertEqual(cfg.server.port, 9876)
        self.assertEqual(cfg.server.auth_token, "srv-secret")
        self.assertEqual(cfg.general.webhook_url, "https://discord.com/api/webhooks/123/abc")

    def test_invalid_numeric_env_vars_raise_config_error(self) -> None:
        bad_cases = [
            {"TESLA_LIVECAM_CAPTURE_DURATION": "not-an-int"},
            {"TESLA_LIVECAM_CAPTURE_DURATION": "0"},
            {"TESLA_LIVECAM_CAPTURE_DURATION": "-5"},
            {"TESLA_LIVECAM_SERVER_PORT": "abc"},
            {"TESLA_LIVECAM_SERVER_PORT": "0"},
            {"TESLA_LIVECAM_SERVER_PORT": "65536"},
        ]
        for env_case in bad_cases:
            with self.subTest(env_case=env_case):
                with patch.dict(os.environ, self._clean_env(env_case), clear=True):
                    with self.assertRaises(ConfigError):
                        load_config()

    def test_vehicle_slug_rejects_path_traversal_and_invalid_chars(self) -> None:
        base_toml = render_default_config()
        bad_slugs = ["../escape", "foo/bar", "foo\\bar", "", "bad slug", "a.b"]
        for slug in bad_slugs:
            with self.subTest(slug=slug):
                p = self.tmp_dir / "bad_slug.toml"
                p.write_text(
                    base_toml.replace('vehicle_slug = "model-y"', f'vehicle_slug = "{slug}"'),
                    encoding="utf-8",
                )
                with patch.dict(os.environ, self._clean_env(), clear=True):
                    with self.assertRaises(ConfigError):
                        load_config(p)

        good_path = self.tmp_dir / "good_slug.toml"
        good_path.write_text(
            base_toml.replace('vehicle_slug = "model-y"', 'vehicle_slug = "Model_Y-2026"'),
            encoding="utf-8",
        )
        with patch.dict(os.environ, self._clean_env(), clear=True):
            cfg = load_config(good_path)
        self.assertEqual(cfg.general.vehicle_slug, "Model_Y-2026")

    def test_invalid_toml_and_bounds_raise_config_error(self) -> None:
        bad_toml = self.tmp_dir / "broken.toml"
        bad_toml.write_text("[general\nvehicle = 'unclosed", encoding="utf-8")
        with patch.dict(os.environ, self._clean_env(), clear=True):
            with self.assertRaises(ConfigError):
                load_config(bad_toml)

        base_toml = render_default_config()
        mutations = [
            ('adapter = "fixture"', 'adapter = "unknown"'),
            ('backend = "local_dir"', 'backend = "s3"'),
            ('resolution = "1280x720"', 'resolution = "badres"'),
            ('method = "pull"', 'method = "magic"'),
            ('method = "PUT"', 'method = "DELETE"'),
            ('max_attempts = 10', 'max_attempts = 0'),
            ('retry_max_seconds = 3600', 'retry_max_seconds = 5'),
            ('webhook_url = ""', 'webhook_url = "ftp://invalid-scheme/hook"'),
            ('webhook_url = ""', 'webhook_url = "not-a-url"'),
            ('webhook_url = ""', 'webhook_url = "http:///missing-host"'),
        ]
        for old, new in mutations:
            with self.subTest(mutation=new):
                p = self.tmp_dir / "mutated.toml"
                p.write_text(base_toml.replace(old, new, 1), encoding="utf-8")
                with patch.dict(os.environ, self._clean_env(), clear=True):
                    with self.assertRaises(ConfigError):
                        load_config(p)

    def test_round2_render_config_and_camera_normalization(self) -> None:
        with patch.dict(os.environ, self._clean_env(), clear=True):
            cfg = load_config()
        cfg.general.webhook_url = "https://hooks.example.test/abc"
        cfg.capture.adb.launch_tesla_app = True
        cfg.capture.keep_audio = False
        cfg.storage.generate_fcpxml = False

        rendered = render_default_config(cfg)
        self.assertIn('webhook_url = "https://hooks.example.test/abc"', rendered)
        self.assertIn("keep_audio = false", rendered)
        self.assertIn('method = "pull"', rendered)
        self.assertIn("launch_tesla_app = true", rendered)
        self.assertIn("generate_fcpxml = false", rendered)

        roundtrip_path = self.tmp_dir / "roundtrip.toml"
        roundtrip_path.write_text(rendered, encoding="utf-8")
        with patch.dict(os.environ, self._clean_env(), clear=True):
            reloaded = load_config(roundtrip_path)
        self.assertEqual(reloaded.general.webhook_url, "https://hooks.example.test/abc")
        self.assertTrue(reloaded.capture.adb.launch_tesla_app)
        self.assertFalse(reloaded.capture.keep_audio)
        self.assertFalse(reloaded.storage.generate_fcpxml)

        with patch.dict(
            os.environ,
            self._clean_env({"TESLA_LIVECAM_WEBHOOK_URL": "not-a-valid-url"}),
            clear=True,
        ):
            with self.assertRaises(ConfigError):
                load_config()

        self.assertEqual(normalize_camera_name(None), "all")
        self.assertEqual(normalize_camera_name(""), "all")
        self.assertEqual(normalize_camera_name("   "), "all")
        for preset in CAMERA_ANGLE_PRESETS:
            with self.subTest(preset=preset):
                self.assertEqual(normalize_camera_name(f" {preset} "), preset)
        self.assertEqual(normalize_camera_name("bumper_cam-1"), "bumper_cam-1")

        for bad_cam in (123, "../escape", "front cam", "cam<xml>", "a" * 65):
            with self.subTest(bad_cam=bad_cam):
                with self.assertRaises(ConfigError):
                    normalize_camera_name(bad_cam)  # type: ignore[arg-type]


class TestJobQueue(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.db_path = self.tmp_dir / "state" / "queue.db"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_mode_and_context_manager_lifecycle(self) -> None:
        with JobQueue(self.db_path) as queue:
            self.assertTrue(self.db_path.exists())
            self.assertEqual(
                queue.counts_by_status(),
                {
                    "captured": 0,
                    "uploading": 0,
                    "uploaded": 0,
                    "pending_retry": 0,
                    "failed": 0,
                },
            )
        conn = sqlite3.connect(self.db_path)
        try:
            mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(str(mode).lower(), "wal")

    def test_enqueue_list_upload_and_duplicate_guards(self) -> None:
        cap = _make_capture_result(self.tmp_dir)
        with JobQueue(self.db_path) as queue:
            job = queue.enqueue(cap, backend="local_dir", max_attempts=3)
            self.assertEqual(job.status, JobStatus.CAPTURED)
            self.assertEqual(job.attempt_count, 0)
            self.assertEqual(
                queue.counts_by_status(),
                {
                    "captured": 1,
                    "uploading": 0,
                    "uploaded": 0,
                    "pending_retry": 0,
                    "failed": 0,
                },
            )

            fetched = queue.get_job(job.id)
            self.assertIsNotNone(fetched)
            self.assertEqual(fetched.filename, cap.media_path.name)
            self.assertIsNone(queue.get_job("nonexistent-id"))

            uploading = queue.mark_uploading(job.id)
            self.assertEqual(uploading.status, JobStatus.UPLOADING)
            self.assertEqual(uploading.attempt_count, 1)

            with self.assertRaises(QueueError):
                queue.mark_uploading(job.id)

            res = UploadResult(
                backend="local_dir",
                remote_id="rem-1",
                remote_uri="/tmp/dest/file.mp4",
                uploaded_at="2026-12-29T18:46:00Z",
                bytes_uploaded=cap.media_info.size_bytes,
            )
            uploaded = queue.mark_uploaded(job.id, res)
            self.assertEqual(uploaded.status, JobStatus.UPLOADED)
            self.assertEqual(uploaded.remote_id, "rem-1")
            self.assertIsNone(uploaded.last_error)
            self.assertIsNone(uploaded.next_retry_at)

            with self.assertRaises(QueueError):
                queue.mark_uploading(job.id)

            listed = queue.list_jobs(status="uploaded", limit=10)
            self.assertEqual([j.id for j in listed], [job.id])

    def test_exponential_backoff_and_max_attempts_failed(self) -> None:
        cap = _make_capture_result(self.tmp_dir)
        t0 = datetime(2026, 12, 29, 12, 0, 0, tzinfo=timezone.utc)
        with JobQueue(self.db_path) as queue:
            job = queue.enqueue(cap, backend="http", max_attempts=4)

            # Attempt 1 -> delay = 10 * 2^0 = 10s
            queue.mark_uploading(job.id)
            j1 = queue.mark_upload_failed(job.id, "err1", retry_base_seconds=10, retry_max_seconds=25, now=t0)
            self.assertEqual(j1.status, JobStatus.PENDING_RETRY)
            self.assertEqual(j1.next_retry_at, "2026-12-29T12:00:10Z")

            # Not due before t0 + 10s
            self.assertEqual(queue.claim_due_retries(now=t0 + timedelta(seconds=9)), [])

            # Attempt 2 -> delay = 10 * 2^1 = 20s
            claimed2 = queue.claim_due_retries(now=t0 + timedelta(seconds=10))
            self.assertEqual(len(claimed2), 1)
            self.assertEqual(claimed2[0].attempt_count, 2)
            j2 = queue.mark_upload_failed(job.id, "err2", retry_base_seconds=10, retry_max_seconds=25, now=t0 + timedelta(seconds=10))
            self.assertEqual(j2.status, JobStatus.PENDING_RETRY)
            self.assertEqual(j2.next_retry_at, "2026-12-29T12:00:30Z")

            # Attempt 3 -> delay = min(10 * 2^2, 25) = 25s
            claimed3 = queue.claim_due_retries(now=t0 + timedelta(seconds=30))
            self.assertEqual(len(claimed3), 1)
            self.assertEqual(claimed3[0].attempt_count, 3)
            j3 = queue.mark_upload_failed(job.id, "err3", retry_base_seconds=10, retry_max_seconds=25, now=t0 + timedelta(seconds=30))
            self.assertEqual(j3.status, JobStatus.PENDING_RETRY)
            self.assertEqual(j3.next_retry_at, "2026-12-29T12:00:55Z")

            # Attempt 4 (>= max_attempts) -> status="failed", next_retry_at=None
            claimed4 = queue.claim_due_retries(now=t0 + timedelta(seconds=55))
            self.assertEqual(len(claimed4), 1)
            self.assertEqual(claimed4[0].attempt_count, 4)
            j4 = queue.mark_upload_failed(job.id, "err4", retry_base_seconds=10, retry_max_seconds=25, now=t0 + timedelta(seconds=55))
            self.assertEqual(j4.status, JobStatus.FAILED)
            self.assertIsNone(j4.next_retry_at)
            self.assertEqual(j4.last_error, "err4")

            # include_failed=False skips failed; include_failed=True claims it
            self.assertEqual(queue.claim_due_retries(now=t0 + timedelta(hours=1), include_failed=False), [])
            claimed_failed = queue.claim_due_retries(now=t0 + timedelta(hours=1), include_failed=True)
            self.assertEqual([c.id for c in claimed_failed], [job.id])

    def test_missing_job_id_raises_queue_error(self) -> None:
        with JobQueue(self.db_path) as queue:
            with self.assertRaises(QueueError):
                queue.mark_uploading("missing-job")
            with self.assertRaises(QueueError):
                queue.mark_uploaded(
                    "missing-job",
                    UploadResult(
                        backend="local_dir",
                        remote_id=None,
                        remote_uri="/tmp/x.mp4",
                        uploaded_at="2026-12-29T12:00:00Z",
                        bytes_uploaded=10,
                    ),
                )
            with self.assertRaises(QueueError):
                queue.mark_upload_failed("missing-job", "boom", 10, 60)
            with self.assertRaises(QueueError):
                queue.claim_due_retries(job_id="missing-job")

    def test_recover_interrupted_and_atomic_claim_across_threads(self) -> None:
        cap1 = _make_capture_result(self.tmp_dir, "clip1.mp4")
        cap2 = _make_capture_result(self.tmp_dir, "clip2.mp4")
        t0 = datetime(2026, 12, 29, 13, 0, 0, tzinfo=timezone.utc)
        with JobQueue(self.db_path) as queue:
            j1 = queue.enqueue(cap1, backend="local_dir", max_attempts=3)
            j2 = queue.enqueue(cap2, backend="local_dir", max_attempts=3)
            queue.mark_uploading(j1.id)

            recovered = queue.recover_interrupted(now=t0)
            self.assertEqual(recovered, 1)
            j1_after = queue.get_job(j1.id)
            j2_after = queue.get_job(j2.id)
            assert j1_after is not None and j2_after is not None
            self.assertEqual(j1_after.status, JobStatus.PENDING_RETRY)
            self.assertEqual(j2_after.status, JobStatus.CAPTURED)

            # 4 threads race to claim the 1 pending_retry job; only 1 thread may succeed.
            claimed_ids: list[str] = []
            lock = threading.Lock()
            barrier = threading.Barrier(4)

            def worker() -> None:
                barrier.wait()
                claimed = queue.claim_due_retries(now=t0, limit=1)
                with lock:
                    claimed_ids.extend(c.id for c in claimed)

            threads = [threading.Thread(target=worker) for _ in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=5)
            self.assertEqual(claimed_ids, [j1.id])

    def test_v010_schema_migration_and_camera_fcpxml_persistence(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        # Pre-create legacy v0.1.0 schema without camera / fcpxml_path columns
        conn = sqlite3.connect(self.db_path)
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
                    note TEXT
                );
                INSERT INTO jobs (
                    id, created_at, updated_at, vehicle, adapter, source_detail,
                    local_path, sidecar_path, filename, sha256, size_bytes,
                    duration_seconds, width, height, codec, fps, nb_frames,
                    status, backend, attempt_count, max_attempts, note
                ) VALUES (
                    'legacy-1', '2026-12-28T00:00:00Z', '2026-12-28T00:00:00Z',
                    '2026 Model Y', 'fixture', 'testsrc2',
                    '/tmp/legacy.mp4', '/tmp/legacy.json', 'legacy.mp4', 'b' * 64, 100,
                    1.0, 320, 240, 'h264', 10.0, 10,
                    'uploaded', 'local_dir', 1, 5, 'legacy-note'
                );
                """
            )
            conn.commit()
        finally:
            conn.close()

        with JobQueue(self.db_path) as queue:
            legacy = queue.get_job("legacy-1")
            self.assertIsNotNone(legacy)
            assert legacy is not None
            self.assertEqual(legacy.camera, "all")
            self.assertIsNone(legacy.fcpxml_path)

            cap = _make_capture_result(self.tmp_dir, "front_clip.mp4")
            fcpxml_path = cap.media_path.with_suffix(".fcpxml")
            fcpxml_path.write_text("<fcpxml version=\"1.10\"/>", encoding="utf-8")
            cap.camera = "front"
            cap.fcpxml_path = fcpxml_path

            enqueued = queue.enqueue(cap, backend="local_dir", max_attempts=3)
            self.assertEqual(enqueued.camera, "front")
            self.assertEqual(enqueued.fcpxml_path, str(fcpxml_path))

            fetched = queue.get_job(enqueued.id)
            assert fetched is not None
            self.assertEqual(fetched.camera, "front")
            self.assertEqual(fetched.fcpxml_path, str(fcpxml_path))

        check_conn = sqlite3.connect(self.db_path)
        try:
            cols = {row[1] for row in check_conn.execute("PRAGMA table_info(jobs)").fetchall()}
        finally:
            check_conn.close()
        self.assertIn("camera", cols)
        self.assertIn("fcpxml_path", cols)

    def test_concurrent_v010_schema_migration_and_init(self) -> None:
        src_dir = str(Path(__file__).resolve().parents[1] / "src")
        env = os.environ.copy()
        env["PYTHONPATH"] = f"{src_dir}:{env['PYTHONPATH']}" if env.get("PYTHONPATH") else src_dir

        v010_schema = """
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
                note TEXT
            );
            INSERT INTO jobs (
                id, created_at, updated_at, vehicle, adapter, source_detail,
                local_path, sidecar_path, filename, sha256, size_bytes,
                duration_seconds, width, height, codec, fps, nb_frames,
                status, backend, attempt_count, max_attempts, note
            ) VALUES (
                'legacy-race-1', '2026-12-28T00:00:00Z', '2026-12-28T00:00:00Z',
                '2026 Model Y', 'fixture', 'testsrc2',
                '/tmp/legacy.mp4', '/tmp/legacy.json', 'legacy.mp4', 'b', 100,
                1.0, 320, 240, 'h264', 10.0, 10,
                'pending_retry', 'local_dir', 1, 5, 'legacy-note'
            );
        """
        script = (
            "import sys, time\n"
            "from pathlib import Path\n"
            "from tesla_livecam.queue import JobQueue\n"
            "db_path, ready_path, go_path = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])\n"
            "ready_path.write_text('1', encoding='utf-8')\n"
            "while not go_path.exists():\n"
            "    time.sleep(0.001)\n"
            "with JobQueue(db_path) as q:\n"
            "    job = q.get_job('legacy-race-1')\n"
            "    assert job is not None and job.camera == 'all'\n"
        )

        for trial in range(4):
            db_path = self.tmp_dir / f"race_v010_{trial}.db"
            go_path = self.tmp_dir / f"go_{trial}"
            conn = sqlite3.connect(db_path)
            try:
                conn.executescript(v010_schema)
                conn.commit()
            finally:
                conn.close()

            ready_paths = [self.tmp_dir / f"ready_{trial}_{i}" for i in range(6)]
            procs = [
                subprocess.Popen(
                    [sys.executable, "-c", script, str(db_path), str(ready_paths[i]), str(go_path)],
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    env=env,
                )
                for i in range(6)
            ]
            deadline = time.monotonic() + 10.0
            while not all(rp.exists() for rp in ready_paths):
                if time.monotonic() > deadline:
                    for p in procs:
                        p.kill()
                    self.fail("Workers did not reach ready barrier in time")
                time.sleep(0.005)
            go_path.write_text("go", encoding="utf-8")

            failures: list[str] = []
            for idx, proc in enumerate(procs):
                out, err = proc.communicate(timeout=15)
                if proc.returncode != 0:
                    failures.append(f"trial={trial} proc={idx} rc={proc.returncode}: {err.strip() or out.strip()}")
            self.assertEqual(failures, [], f"Concurrent v0.1.0 migration failed: {failures}")


class TestFlockGuard(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self.lock_path = self.tmp_dir / "test.lock"

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_flock_guard_mutual_exclusion_across_threads(self) -> None:
        active = 0
        max_active = 0
        guard_lock = threading.Lock()

        def worker() -> None:
            nonlocal active, max_active
            for _ in range(5):
                with flock_guard(self.lock_path):
                    with guard_lock:
                        active += 1
                        max_active = max(max_active, active)
                    time.sleep(0.01)
                    with guard_lock:
                        active -= 1

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=10)
        self.assertEqual(max_active, 1)

    def test_flock_guard_mutual_exclusion_across_processes(self) -> None:
        log_file = self.tmp_dir / "events.log"
        ready_file = self.tmp_dir / "p1_ready"
        src_dir = str(Path(__file__).resolve().parents[1] / "src")
        env = os.environ.copy()
        env["PYTHONPATH"] = f"{src_dir}:{env['PYTHONPATH']}" if env.get("PYTHONPATH") else src_dir

        script = (
            "import sys, time\n"
            "from pathlib import Path\n"
            "from tesla_livecam.queue import flock_guard\n"
            "tag, lock_p, log_p, ready_p, hold = sys.argv[1:6]\n"
            "with flock_guard(Path(lock_p)):\n"
            "    if ready_p != '-':\n"
            "        Path(ready_p).write_text('1')\n"
            "    with open(log_p, 'a', encoding='utf-8') as fh:\n"
            "        fh.write(f'{tag}:enter\\n')\n"
            "    time.sleep(float(hold))\n"
            "    with open(log_p, 'a', encoding='utf-8') as fh:\n"
            "        fh.write(f'{tag}:exit\\n')\n"
        )

        p1 = subprocess.Popen(
            [sys.executable, "-c", script, "p1", str(self.lock_path), str(log_file), str(ready_file), "0.35"],
            env=env,
        )
        deadline = time.monotonic() + 5.0
        while not ready_file.exists():
            if time.monotonic() > deadline:
                p1.kill()
                self.fail("Process 1 did not acquire flock in time")
            time.sleep(0.01)

        p2 = subprocess.Popen(
            [sys.executable, "-c", script, "p2", str(self.lock_path), str(log_file), "-", "0.05"],
            env=env,
        )
        rc1 = p1.wait(timeout=10)
        rc2 = p2.wait(timeout=10)
        self.assertEqual(rc1, 0)
        self.assertEqual(rc2, 0)

        events = log_file.read_text(encoding="utf-8").strip().splitlines()
        self.assertEqual(events, ["p1:enter", "p1:exit", "p2:enter", "p2:exit"])


if __name__ == "__main__":
    unittest.main()
