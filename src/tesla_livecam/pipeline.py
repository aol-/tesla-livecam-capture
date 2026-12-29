"""End-to-end capture, queue, and upload orchestration pipeline."""

from __future__ import annotations

import contextlib
import logging
from pathlib import Path
from typing import Any

from tesla_livecam.capture import capture_recording
from tesla_livecam.config import AppConfig
from tesla_livecam.errors import QueueError
from tesla_livecam.media import update_sidecar_from_job
from tesla_livecam.models import JobRecord, RetrySummary
from tesla_livecam.notify import send_notification
from tesla_livecam.queue import JobQueue, flock_guard
from tesla_livecam.storage import StorageBackend, get_storage_backend

logger = logging.getLogger(__name__)


class LivecamPipeline:
    """Coordinates cross-process locking, capture, SQLite queueing, and storage uploads."""

    def __init__(
        self,
        config: AppConfig,
        queue: JobQueue | None = None,
        storage_override: StorageBackend | None = None,
    ) -> None:
        self.config = config
        self.state_dir = Path(config.general.state_dir).expanduser()
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self._owns_queue = queue is None
        self.queue = queue if queue is not None else JobQueue(self.state_dir / "queue.db")
        self.storage_override = storage_override
        self.capture_lock_path = self.state_dir / "capture.lock"
        self.upload_lock_path = self.state_dir / "upload.lock"

    def close(self) -> None:
        if self._owns_queue:
            self.queue.close()

    def __enter__(self) -> LivecamPipeline:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def capture_and_upload(
        self,
        adapter_override: str | None = None,
        duration_override: int | None = None,
        note: str | None = None,
        no_upload: bool = False,
        camera: str | None = None,
    ) -> JobRecord:
        """Capture a recording under capture.lock, enqueue it, and upload unless no_upload=True."""
        self.state_dir.mkdir(parents=True, exist_ok=True)
        backend_name = (
            self.storage_override.name
            if self.storage_override is not None
            else self.config.storage.backend
        )

        with flock_guard(self.capture_lock_path):
            capture_result = capture_recording(
                self.config,
                adapter_override=adapter_override,
                duration_override=duration_override,
                note=note,
                camera=camera,
            )
            job = self.queue.enqueue(
                capture_result,
                backend=backend_name,
                max_attempts=self.config.storage.max_attempts,
            )

        if no_upload:
            send_notification(
                self.config.general.notify,
                "Tesla Live-Cam Captured",
                f"Saved locally (upload skipped): {job.filename}",
                urgency="normal",
            )
            return job

        return self.upload_job(job.id)

    def upload_job(
        self,
        job_id: str,
        *,
        _already_claimed: bool = False,
        _holds_upload_lock: bool = False,
    ) -> JobRecord:
        """Upload a queued job, updating queue state and sidecar metadata.

        Never raises UploadError back to callers after a job is already queued;
        instead marks pending_retry/failed and updates the local sidecar.
        """
        lock_ctx = (
            contextlib.nullcontext()
            if _holds_upload_lock
            else flock_guard(self.upload_lock_path)
        )

        with lock_ctx:
            if not _already_claimed:
                job = self.queue.mark_uploading(job_id)
            else:
                job = self.queue.get_job(job_id)
                if job is None:
                    raise QueueError(f"Job not found: {job_id}")

            try:
                backend = (
                    self.storage_override
                    if self.storage_override is not None
                    else get_storage_backend(self.config)
                )
                result = backend.upload(job)
                updated = self.queue.mark_uploaded(job.id, result)
                update_sidecar_from_job(updated, fcpxml_remote_uri=result.fcpxml_remote_uri)

                if self.config.general.delete_local_after_upload is True:
                    for path_str in (updated.local_path, updated.sidecar_path, updated.fcpxml_path):
                        if path_str:
                            try:
                                Path(path_str).unlink(missing_ok=True)
                            except OSError as exc:
                                logger.warning(
                                    "Failed to delete local file %s after upload: %s",
                                    path_str,
                                    exc,
                                )

                send_notification(
                    self.config.general.notify,
                    "Tesla Live-Cam Saved & Uploaded",
                    f"{updated.filename} -> {result.remote_uri}",
                    urgency="normal",
                )
                return updated
            except Exception as exc:
                error_msg = str(exc) or exc.__class__.__name__
                logger.warning("Upload failed for job %s (%s): %s", job.id, job.filename, error_msg)
                updated = self.queue.mark_upload_failed(
                    job.id,
                    error_msg,
                    retry_base_seconds=self.config.storage.retry_base_seconds,
                    retry_max_seconds=self.config.storage.retry_max_seconds,
                )
                update_sidecar_from_job(updated)

                if updated.status == "failed":
                    send_notification(
                        self.config.general.notify,
                        "Tesla Live-Cam Upload Failed",
                        f"Saved locally ({updated.filename}); max attempts reached: {error_msg}",
                        urgency="critical",
                    )
                else:
                    send_notification(
                        self.config.general.notify,
                        "Tesla Live-Cam Upload Queued",
                        f"Saved locally — upload queued for retry ({updated.filename}): {error_msg}",
                        urgency="normal",
                    )
                return updated

    def retry_pending(
        self,
        include_failed: bool = False,
        job_id: str | None = None,
    ) -> RetrySummary:
        """Recover interrupted uploads and process due retry jobs one at a time."""
        with flock_guard(self.upload_lock_path):
            recovered = self.queue.recover_interrupted()
            if recovered:
                logger.info("Recovered %d interrupted upload(s) to pending_retry", recovered)

        if job_id is not None:
            target = self.queue.get_job(job_id)
            if target is None:
                raise QueueError(f"Job not found: {job_id}")
            if target.status == "uploaded":
                return RetrySummary(
                    checked=1,
                    succeeded=0,
                    requeued=0,
                    failed=0,
                    skipped=1,
                    errors=[],
                )

        checked = 0
        succeeded = 0
        requeued = 0
        failed = 0
        skipped = 0
        errors: list[str] = []

        while True:
            with flock_guard(self.upload_lock_path):
                claimed = self.queue.claim_due_retries(
                    include_failed=include_failed,
                    job_id=job_id,
                    limit=1,
                )
                if not claimed:
                    if job_id is not None and checked == 0:
                        checked = 1
                        skipped = 1
                    break

                job = claimed[0]
                checked += 1
                updated = self.upload_job(
                    job.id,
                    _already_claimed=True,
                    _holds_upload_lock=True,
                )

            if updated.status == "uploaded":
                succeeded += 1
            elif updated.status == "failed":
                failed += 1
                if updated.last_error:
                    errors.append(f"{updated.id}: {updated.last_error}")
            else:
                requeued += 1
                if updated.last_error:
                    errors.append(f"{updated.id}: {updated.last_error}")

            if job_id is not None:
                break

        return RetrySummary(
            checked=checked,
            succeeded=succeeded,
            requeued=requeued,
            failed=failed,
            skipped=skipped,
            errors=errors,
        )
