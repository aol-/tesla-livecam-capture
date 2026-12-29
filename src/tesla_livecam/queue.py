"""Durable SQLite job queue and cross-process flock guard."""

from __future__ import annotations

import fcntl
import json
import sqlite3
import threading
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from tesla_livecam.errors import QueueError
from tesla_livecam.models import (
    TESLA_USB_CAMERAS,
    VALID_JOB_STATUSES,
    CaptureResult,
    JobRecord,
    JobStatus,
    UploadResult,
    format_iso_utc,
    utc_now_iso,
)

_THREAD_LOCKS_MUTEX = threading.Lock()
_THREAD_LOCKS: dict[Path, threading.Lock] = {}


def _get_thread_lock(lock_path: Path) -> threading.Lock:
    resolved = lock_path.resolve()
    with _THREAD_LOCKS_MUTEX:
        lock = _THREAD_LOCKS.get(resolved)
        if lock is None:
            lock = threading.Lock()
            _THREAD_LOCKS[resolved] = lock
        return lock


@contextmanager
def flock_guard(lock_path: Path) -> Iterator[None]:
    """Acquire both an in-process thread lock and an OS-level fcntl.flock lock."""
    path = Path(lock_path)
    thread_lock = _get_thread_lock(path)
    with thread_lock:
        path.parent.mkdir(parents=True, exist_ok=True)
        fh = path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                try:
                    fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            fh.close()


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS jobs (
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
    camera TEXT NOT NULL DEFAULT 'all',
    fcpxml_path TEXT,
    event_id TEXT,
    has_sei INTEGER NOT NULL DEFAULT 0,
    sei_json TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_status_retry ON jobs(status, next_retry_at);
"""

_CAMERA_SORT_RANK: dict[str, int] = {
    cam: idx for idx, cam in enumerate(TESLA_USB_CAMERAS)
}


def _coerce_utc(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    if now.tzinfo is None:
        return now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


class JobQueue:
    """Thread-safe, WAL-mode SQLite persistent job queue."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._closed = False
        self._conn: sqlite3.Connection | None = None
        try:
            conn = sqlite3.connect(
                str(self.db_path),
                timeout=5.0,
                isolation_level=None,
                check_same_thread=False,
            )
            self._conn = conn
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=5000;")
            with flock_guard(self.db_path.with_suffix(".init.lock")):
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("PRAGMA synchronous=NORMAL;")
                conn.executescript(_SCHEMA_SQL)
                existing_cols = {
                    str(row["name"])
                    for row in conn.execute("PRAGMA table_info(jobs)").fetchall()
                }
                if "camera" not in existing_cols:
                    conn.execute(
                        "ALTER TABLE jobs ADD COLUMN camera TEXT NOT NULL DEFAULT 'all'"
                    )
                if "fcpxml_path" not in existing_cols:
                    conn.execute(
                        "ALTER TABLE jobs ADD COLUMN fcpxml_path TEXT"
                    )
                if "event_id" not in existing_cols:
                    conn.execute(
                        "ALTER TABLE jobs ADD COLUMN event_id TEXT"
                    )
                if "has_sei" not in existing_cols:
                    conn.execute(
                        "ALTER TABLE jobs ADD COLUMN has_sei INTEGER NOT NULL DEFAULT 0"
                    )
                if "sei_json" not in existing_cols:
                    conn.execute(
                        "ALTER TABLE jobs ADD COLUMN sei_json TEXT"
                    )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_jobs_event_id ON jobs(event_id);"
                )
        except sqlite3.Error as exc:
            if self._conn is not None:
                try:
                    self._conn.close()
                except sqlite3.Error:
                    pass
                self._conn = None
            raise QueueError(f"Failed to initialize SQLite queue at {self.db_path}: {exc}") from exc

    def _ensure_open(self) -> None:
        if self._closed:
            raise QueueError("JobQueue is closed")

    def close(self) -> None:
        """Close the underlying SQLite connection cleanly."""
        with self._lock:
            if not self._closed:
                self._closed = True
                self._conn.close()

    def __enter__(self) -> JobQueue:
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        self.close()

    @contextmanager
    def _begin_immediate(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._ensure_open()
            try:
                self._conn.execute("BEGIN IMMEDIATE")
            except sqlite3.Error as exc:
                raise QueueError(f"Failed to begin SQLite transaction: {exc}") from exc
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except QueueError:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise
            except sqlite3.Error as exc:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise QueueError(f"SQLite queue transaction failed: {exc}") from exc
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def enqueue(self, capture_result: CaptureResult, backend: str, max_attempts: int) -> JobRecord:
        """Insert a newly captured recording into the queue with status 'captured'."""
        if max_attempts < 1:
            raise QueueError(f"max_attempts must be >= 1 (got {max_attempts})")
        job_id = uuid.uuid4().hex
        now_iso = utc_now_iso()
        created_at = capture_result.created_at or now_iso
        media = capture_result.media_info

        camera = capture_result.camera or "all"
        fcpxml_path = str(capture_result.fcpxml_path) if capture_result.fcpxml_path else None
        event_id = capture_result.event_id
        has_sei = 1 if capture_result.has_sei else 0
        sei_json = (
            json.dumps(capture_result.sei_summary)
            if capture_result.sei_summary is not None
            else None
        )

        with self._begin_immediate() as conn:
            conn.execute(
                """
                INSERT INTO jobs (
                    id, created_at, updated_at, vehicle, adapter, source_detail,
                    local_path, sidecar_path, filename, sha256, size_bytes,
                    duration_seconds, width, height, codec, fps, nb_frames,
                    status, backend, attempt_count, max_attempts,
                    next_retry_at, last_error, remote_id, remote_uri, uploaded_at, note,
                    camera, fcpxml_path, event_id, has_sei, sei_json
                ) VALUES (
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?,
                    ?, ?, 0, ?,
                    NULL, NULL, NULL, NULL, NULL, ?,
                    ?, ?, ?, ?, ?
                )
                """,
                (
                    job_id,
                    created_at,
                    now_iso,
                    capture_result.vehicle,
                    capture_result.adapter,
                    capture_result.source_detail,
                    str(capture_result.media_path),
                    str(capture_result.sidecar_path),
                    capture_result.media_path.name,
                    media.sha256,
                    media.size_bytes,
                    media.duration_seconds,
                    media.width,
                    media.height,
                    media.codec,
                    media.fps,
                    media.nb_frames,
                    JobStatus.CAPTURED.value,
                    backend,
                    max_attempts,
                    capture_result.note,
                    camera,
                    fcpxml_path,
                    event_id,
                    has_sei,
                    sei_json,
                ),
            )
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                raise QueueError(f"Failed to read back enqueued job {job_id}")
            return JobRecord.from_row(row)

    def get_job(self, job_id: str) -> JobRecord | None:
        """Fetch a single job by ID, or return None if not found."""
        with self._lock:
            self._ensure_open()
            try:
                row = self._conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            except sqlite3.Error as exc:
                raise QueueError(f"Failed to query job {job_id}: {exc}") from exc
            return JobRecord.from_row(row) if row is not None else None

    def list_jobs(self, status: str | None = None, limit: int = 50) -> list[JobRecord]:
        """List jobs ordered newest first, optionally filtered by status."""
        if status is not None and status not in VALID_JOB_STATUSES:
            raise QueueError(f"Invalid job status filter: {status!r}")
        if limit < 1:
            return []
        with self._lock:
            self._ensure_open()
            try:
                if status is not None:
                    rows = self._conn.execute(
                        "SELECT * FROM jobs WHERE status = ? ORDER BY created_at DESC, rowid DESC LIMIT ?",
                        (status, limit),
                    ).fetchall()
                else:
                    rows = self._conn.execute(
                        "SELECT * FROM jobs ORDER BY created_at DESC, rowid DESC LIMIT ?",
                        (limit,),
                    ).fetchall()
            except sqlite3.Error as exc:
                raise QueueError(f"Failed to list jobs: {exc}") from exc
            return [JobRecord.from_row(row) for row in rows]

    def find_ingested_job(
        self,
        event_id: str,
        filename: str,
        sha256: str,
    ) -> JobRecord | None:
        """Find an existing job matching `(event_id, filename, sha256)` for idempotent deduplication."""
        with self._lock:
            self._ensure_open()
            try:
                row = self._conn.execute(
                    """
                    SELECT * FROM jobs
                    WHERE event_id = ? AND filename = ? AND sha256 = ?
                    ORDER BY rowid DESC
                    LIMIT 1
                    """,
                    (event_id, filename, sha256),
                ).fetchone()
            except sqlite3.Error as exc:
                raise QueueError(
                    f"Failed querying deduplicated job for {event_id}/{filename}: {exc}"
                ) from exc
            return JobRecord.from_row(row) if row is not None else None

    def list_event_jobs(self, event_id: str) -> list[JobRecord]:
        """Return all jobs for `event_id` ordered in canonical 6-camera (`front`-first) order."""
        with self._lock:
            self._ensure_open()
            try:
                rows = self._conn.execute(
                    "SELECT * FROM jobs WHERE event_id = ? ORDER BY rowid DESC",
                    (event_id,),
                ).fetchall()
            except sqlite3.Error as exc:
                raise QueueError(f"Failed listing jobs for event {event_id}: {exc}") from exc

        jobs = [JobRecord.from_row(r) for r in rows]
        jobs.sort(key=lambda j: (_CAMERA_SORT_RANK.get(j.camera, 99), j.camera, j.filename))
        return jobs

    def list_events_grouped(self, limit: int = 50) -> list[tuple[str, list[JobRecord]]]:
        """Return up to `limit` non-null `event_id` bundles ordered newest event first."""
        if limit < 1:
            return []
        with self._lock:
            self._ensure_open()
            try:
                ev_rows = self._conn.execute(
                    """
                    SELECT event_id
                    FROM jobs
                    WHERE event_id IS NOT NULL AND TRIM(event_id) != ''
                    GROUP BY event_id
                    ORDER BY MAX(created_at) DESC, MAX(rowid) DESC
                    LIMIT ?
                    """,
                    (limit,),
                ).fetchall()
                event_ids = [str(r["event_id"]) for r in ev_rows]
                if not event_ids:
                    return []
                placeholders = ", ".join("?" for _ in event_ids)
                job_rows = self._conn.execute(
                    f"SELECT * FROM jobs WHERE event_id IN ({placeholders}) ORDER BY rowid DESC",
                    tuple(event_ids),
                ).fetchall()
            except sqlite3.Error as exc:
                raise QueueError(f"Failed listing grouped events: {exc}") from exc

        by_event: dict[str, list[JobRecord]] = {eid: [] for eid in event_ids}
        for r in job_rows:
            rec = JobRecord.from_row(r)
            if rec.event_id in by_event:
                by_event[rec.event_id].append(rec)

        result: list[tuple[str, list[JobRecord]]] = []
        for eid in event_ids:
            items = by_event[eid]
            items.sort(key=lambda j: (_CAMERA_SORT_RANK.get(j.camera, 99), j.camera, j.filename))
            result.append((eid, items))
        return result

    def counts_by_status(self) -> dict[str, int]:
        """Return a mapping of every valid JobStatus to its current row count."""
        counts = {status: 0 for status in VALID_JOB_STATUSES}
        with self._lock:
            self._ensure_open()
            try:
                rows = self._conn.execute(
                    "SELECT status, COUNT(*) AS cnt FROM jobs GROUP BY status"
                ).fetchall()
            except sqlite3.Error as exc:
                raise QueueError(f"Failed to count jobs by status: {exc}") from exc
            for row in rows:
                counts[str(row["status"])] = int(row["cnt"])
        return counts

    def mark_uploading(self, job_id: str) -> JobRecord:
        """Atomically transition a job into 'uploading' and increment attempt_count."""
        with self._begin_immediate() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                raise QueueError(f"Job not found: {job_id}")
            current_status = str(row["status"])
            if current_status in (JobStatus.UPLOADING.value, JobStatus.UPLOADED.value):
                raise QueueError(
                    f"Cannot transition job {job_id} to uploading from status {current_status!r}"
                )
            now_iso = utc_now_iso()
            conn.execute(
                """
                UPDATE jobs
                SET status = ?, attempt_count = attempt_count + 1, updated_at = ?
                WHERE id = ?
                """,
                (JobStatus.UPLOADING.value, now_iso, job_id),
            )
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if updated is None:
                raise QueueError(f"Job vanished during mark_uploading: {job_id}")
            return JobRecord.from_row(updated)

    def mark_uploaded(self, job_id: str, result: UploadResult) -> JobRecord:
        """Atomically mark a job as uploaded and clear retry/error state."""
        with self._begin_immediate() as conn:
            row = conn.execute("SELECT id FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                raise QueueError(f"Job not found: {job_id}")
            now_iso = utc_now_iso()
            conn.execute(
                """
                UPDATE jobs
                SET status = ?, remote_id = ?, remote_uri = ?, uploaded_at = ?,
                    last_error = NULL, next_retry_at = NULL, updated_at = ?
                WHERE id = ?
                """,
                (
                    JobStatus.UPLOADED.value,
                    result.remote_id,
                    result.remote_uri,
                    result.uploaded_at,
                    now_iso,
                    job_id,
                ),
            )
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if updated is None:
                raise QueueError(f"Job vanished during mark_uploaded: {job_id}")
            return JobRecord.from_row(updated)

    def mark_upload_failed(
        self,
        job_id: str,
        error: str,
        retry_base_seconds: int,
        retry_max_seconds: int,
        now: datetime | None = None,
    ) -> JobRecord:
        """Record a failed upload attempt, scheduling exponential backoff or marking 'failed'."""
        now_dt = _coerce_utc(now)
        now_iso = format_iso_utc(now_dt)

        with self._begin_immediate() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                raise QueueError(f"Job not found: {job_id}")

            attempt_count = int(row["attempt_count"])
            max_attempts = int(row["max_attempts"])

            if attempt_count >= max_attempts:
                new_status = JobStatus.FAILED.value
                next_retry_at: str | None = None
            else:
                new_status = JobStatus.PENDING_RETRY.value
                exponent = max(attempt_count - 1, 0)
                delay = min(retry_base_seconds * (2**exponent), retry_max_seconds)
                next_retry_at = format_iso_utc(now_dt + timedelta(seconds=delay))

            conn.execute(
                """
                UPDATE jobs
                SET status = ?, next_retry_at = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (new_status, next_retry_at, error, now_iso, job_id),
            )
            updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if updated is None:
                raise QueueError(f"Job vanished during mark_upload_failed: {job_id}")
            return JobRecord.from_row(updated)

    def recover_interrupted(self, now: datetime | None = None) -> int:
        """Reset any jobs stuck in 'uploading' back to 'pending_retry'."""
        now_iso = format_iso_utc(_coerce_utc(now))
        with self._begin_immediate() as conn:
            cursor = conn.execute(
                """
                UPDATE jobs
                SET status = ?, next_retry_at = ?, last_error = ?, updated_at = ?
                WHERE status = ?
                """,
                (
                    JobStatus.PENDING_RETRY.value,
                    now_iso,
                    "Recovered interrupted upload",
                    now_iso,
                    JobStatus.UPLOADING.value,
                ),
            )
            return int(cursor.rowcount)

    def claim_due_retries(
        self,
        now: datetime | None = None,
        include_failed: bool = False,
        job_id: str | None = None,
        limit: int = 1,
    ) -> list[JobRecord]:
        """Atomically select and claim due retry jobs into 'uploading' state."""
        now_iso = format_iso_utc(_coerce_utc(now))

        with self._begin_immediate() as conn:
            if job_id is not None:
                row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
                if row is None:
                    raise QueueError(f"Job not found: {job_id}")
                if limit < 1:
                    return []
                eligible = {JobStatus.CAPTURED.value, JobStatus.PENDING_RETRY.value}
                if include_failed:
                    eligible.add(JobStatus.FAILED.value)
                if str(row["status"]) not in eligible:
                    return []
                selected_ids = [str(row["id"])]
            else:
                if limit < 1:
                    return []
                if include_failed:
                    rows = conn.execute(
                        """
                        SELECT id FROM jobs
                        WHERE (status = ? AND (next_retry_at IS NULL OR next_retry_at <= ?))
                           OR status = ?
                        ORDER BY created_at ASC, rowid ASC
                        LIMIT ?
                        """,
                        (
                            JobStatus.PENDING_RETRY.value,
                            now_iso,
                            JobStatus.FAILED.value,
                            limit,
                        ),
                    ).fetchall()
                else:
                    rows = conn.execute(
                        """
                        SELECT id FROM jobs
                        WHERE status = ? AND (next_retry_at IS NULL OR next_retry_at <= ?)
                        ORDER BY created_at ASC, rowid ASC
                        LIMIT ?
                        """,
                        (
                            JobStatus.PENDING_RETRY.value,
                            now_iso,
                            limit,
                        ),
                    ).fetchall()
                selected_ids = [str(row["id"]) for row in rows]

            if not selected_ids:
                return []

            claimed: list[JobRecord] = []
            for claimed_id in selected_ids:
                conn.execute(
                    """
                    UPDATE jobs
                    SET status = ?, attempt_count = attempt_count + 1, updated_at = ?
                    WHERE id = ?
                    """,
                    (JobStatus.UPLOADING.value, now_iso, claimed_id),
                )
                updated = conn.execute("SELECT * FROM jobs WHERE id = ?", (claimed_id,)).fetchone()
                if updated is None:
                    raise QueueError(f"Claimed job vanished: {claimed_id}")
                claimed.append(JobRecord.from_row(updated))
            return claimed
