"""Local HTTP trigger and status server for tesla-livecam."""

from __future__ import annotations

import dataclasses
import hmac
import json
import logging
import signal
import threading
import urllib.parse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from tesla_livecam import __version__
from tesla_livecam.config import AppConfig
from tesla_livecam.errors import (
    AdapterUnavailableError,
    CaptureError,
    ConfigError,
    MediaValidationError,
    QueueError,
)
from tesla_livecam.models import VALID_JOB_STATUSES
from tesla_livecam.notify import send_notification
from tesla_livecam.pipeline import LivecamPipeline
from tesla_livecam.queue import flock_guard

logger = logging.getLogger(__name__)

MAX_POST_BODY_BYTES = 65536
VALID_CAPTURE_ADAPTERS = ("adb", "stream", "command", "fixture")


class _PayloadTooLargeError(Exception):
    """Raised when an HTTP request body exceeds MAX_POST_BODY_BYTES."""


class _BadRequestError(Exception):
    """Raised when an HTTP request body or parameter is malformed."""

    def __init__(self, message: str, *, close_connection: bool = False) -> None:
        super().__init__(message)
        self.close_connection = close_connection


class _LivecamRequestHandler(BaseHTTPRequestHandler):
    """HTTP request handler for LivecamHTTPServer."""

    protocol_version = "HTTP/1.1"
    server: LivecamHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        logger.debug("HTTP %s - %s", self.address_string(), format % args)

    def _send_json(
        self,
        status_code: int,
        payload: dict[str, Any],
        extra_headers: dict[str, str] | None = None,
        close_connection: bool = False,
    ) -> None:
        body = json.dumps(payload).encode("utf-8")
        if close_connection:
            self.close_connection = True
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        if close_connection:
            self.send_header("Connection", "close")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _check_auth(self) -> bool:
        expected = self.server.config.server.auth_token
        if not expected:
            return True

        auth_header = self.headers.get("Authorization", "")
        if auth_header:
            parts = auth_header.split(None, 1)
            if len(parts) == 2 and parts[0].lower() == "bearer":
                if hmac.compare_digest(parts[1], expected):
                    return True

        token_header = self.headers.get("X-Tesla-Livecam-Token", "")
        if token_header and hmac.compare_digest(token_header, expected):
            return True

        self._send_json(
            HTTPStatus.UNAUTHORIZED,
            {"error": "Unauthorized"},
            extra_headers={"WWW-Authenticate": "Bearer"},
            close_connection=True,
        )
        return False

    def _read_chunked_body(self) -> bytes:
        chunks: list[bytes] = []
        total_bytes = 0

        while True:
            header_line = self.rfile.readline(4096)
            if not header_line:
                raise _BadRequestError(
                    "Unexpected EOF reading chunked request body",
                    close_connection=True,
                )
            if not header_line.endswith(b"\n"):
                raise _BadRequestError(
                    "Chunk header line too long",
                    close_connection=True,
                )

            size_text = header_line.rstrip(b"\r\n").split(b";", 1)[0].strip()
            if not size_text or any(c not in b"0123456789abcdefABCDEF" for c in size_text):
                raise _BadRequestError(
                    "Malformed chunk size in Transfer-Encoding: chunked body",
                    close_connection=True,
                )

            chunk_size = int(size_text, 16)
            if chunk_size == 0:
                while True:
                    trailer_line = self.rfile.readline(4096)
                    if not trailer_line:
                        raise _BadRequestError(
                            "Unexpected EOF reading chunked trailers",
                            close_connection=True,
                        )
                    if not trailer_line.endswith(b"\n"):
                        raise _BadRequestError(
                            "Chunked trailer line too long",
                            close_connection=True,
                        )
                    if trailer_line in (b"\r\n", b"\n"):
                        break
                break

            if total_bytes + chunk_size > MAX_POST_BODY_BYTES:
                raise _PayloadTooLargeError("Request body too large")

            chunk_data = self.rfile.read(chunk_size)
            if len(chunk_data) != chunk_size:
                raise _BadRequestError(
                    "Unexpected EOF reading chunked data",
                    close_connection=True,
                )
            chunks.append(chunk_data)
            total_bytes += chunk_size

            crlf = self.rfile.readline(4)
            if crlf not in (b"\r\n", b"\n"):
                raise _BadRequestError(
                    "Malformed chunk terminator in Transfer-Encoding: chunked body",
                    close_connection=True,
                )

        return b"".join(chunks)

    def _read_json_body(self) -> dict[str, Any]:
        transfer_encoding = self.headers.get("Transfer-Encoding")
        if transfer_encoding is not None and transfer_encoding.strip():
            if transfer_encoding.strip().lower() != "chunked":
                raise _BadRequestError(
                    f"Unsupported Transfer-Encoding: {transfer_encoding.strip()!r}",
                    close_connection=True,
                )
            raw_bytes = self._read_chunked_body()
        else:
            raw_len = self.headers.get("Content-Length")
            if raw_len is None or raw_len.strip() == "":
                content_length = 0
            else:
                try:
                    content_length = int(raw_len.strip())
                except ValueError as exc:
                    raise _BadRequestError(
                        "Invalid Content-Length header",
                        close_connection=True,
                    ) from exc
                if content_length < 0:
                    raise _BadRequestError(
                        "Negative Content-Length header",
                        close_connection=True,
                    )

            if content_length > MAX_POST_BODY_BYTES:
                raise _PayloadTooLargeError("Request body too large")

            if content_length == 0:
                return {}

            raw_bytes = self.rfile.read(content_length)
            if len(raw_bytes) != content_length:
                raise _BadRequestError(
                    "Incomplete request body",
                    close_connection=True,
                )

        if len(raw_bytes) > MAX_POST_BODY_BYTES:
            raise _PayloadTooLargeError("Request body too large")
        if not raw_bytes.strip():
            return {}

        try:
            decoded = raw_bytes.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise _BadRequestError("Request body must be valid UTF-8") from exc

        try:
            parsed = json.loads(decoded)
        except json.JSONDecodeError as exc:
            raise _BadRequestError(f"Invalid JSON body: {exc}") from exc

        if not isinstance(parsed, dict):
            raise _BadRequestError("Request JSON body must be an object")
        return parsed

    def do_GET(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        if path == "/health":
            counts = self.server.pipeline.queue.counts_by_status()
            self._send_json(
                HTTPStatus.OK,
                {
                    "status": "ok",
                    "version": __version__,
                    "capture_adapter": self.server.config.capture.adapter,
                    "storage_backend": self.server.config.storage.backend,
                    "queue_counts": counts,
                },
            )
            return

        if path == "/jobs":
            query = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)
            status_filter: str | None = None
            if "status" in query and query["status"]:
                status_filter = query["status"][0]
                if status_filter not in VALID_JOB_STATUSES:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": f"Invalid status filter: {status_filter!r}"},
                    )
                    return

            limit = 50
            if "limit" in query and query["limit"]:
                try:
                    limit = int(query["limit"][0])
                except ValueError:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": f"Invalid limit parameter: {query['limit'][0]!r}"},
                    )
                    return
                if limit < 1 or limit > 500:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "limit must be between 1 and 500"},
                    )
                    return

            jobs = self.server.pipeline.queue.list_jobs(status=status_filter, limit=limit)
            self._send_json(
                HTTPStatus.OK,
                {"jobs": [job.to_dict() for job in jobs]},
            )
            return

        if path.startswith("/jobs/"):
            raw_job_id = path[len("/jobs/"):]
            job_id = urllib.parse.unquote(raw_job_id).strip("/")
            if not job_id or "/" in job_id:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"})
                return
            job = self.server.pipeline.queue.get_job(job_id)
            if job is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"})
                return
            self._send_json(HTTPStatus.OK, {"job": job.to_dict()})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        if path not in ("/trigger", "/retry"):
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"})
            return

        if not self._check_auth():
            return

        try:
            body = self._read_json_body()
        except _PayloadTooLargeError as exc:
            self._send_json(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                {"error": str(exc)},
                close_connection=True,
            )
            return
        except _BadRequestError as exc:
            payload: dict[str, Any] = {"error": str(exc)}
            if path == "/trigger":
                payload["capture_ok"] = False
                payload["upload_ok"] = False
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                payload,
                close_connection=exc.close_connection,
            )
            return

        if path == "/trigger":
            self._handle_trigger(body)
        elif path == "/retry":
            self._handle_retry(body)

    def _handle_trigger(self, body: dict[str, Any]) -> None:
        duration: int | None = None
        if "duration" in body and body["duration"] is not None:
            raw_dur = body["duration"]
            if isinstance(raw_dur, bool) or not isinstance(raw_dur, int) or raw_dur <= 0:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "error": "'duration' must be a positive integer",
                        "capture_ok": False,
                        "upload_ok": False,
                    },
                )
                return
            duration = raw_dur

        adapter: str | None = None
        if "adapter" in body and body["adapter"] is not None:
            raw_adapter = body["adapter"]
            if not isinstance(raw_adapter, str) or raw_adapter not in VALID_CAPTURE_ADAPTERS:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "error": f"'adapter' must be one of {VALID_CAPTURE_ADAPTERS}",
                        "capture_ok": False,
                        "upload_ok": False,
                    },
                )
                return
            adapter = raw_adapter

        note: str | None = None
        if "note" in body and body["note"] is not None:
            raw_note = body["note"]
            if not isinstance(raw_note, str):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "error": "'note' must be a string",
                        "capture_ok": False,
                        "upload_ok": False,
                    },
                )
                return
            note = raw_note

        async_mode = False
        if "async" in body and body["async"] is not None:
            raw_async = body["async"]
            if not isinstance(raw_async, bool):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "error": "'async' must be a boolean",
                        "capture_ok": False,
                        "upload_ok": False,
                    },
                )
                return
            async_mode = raw_async

        if async_mode:
            thread = threading.Thread(
                target=self.server._run_async_trigger,
                args=(adapter, duration, note),
                daemon=True,
                name="tesla-livecam-async-trigger",
            )
            thread.start()
            self._send_json(
                HTTPStatus.ACCEPTED,
                {
                    "status": "accepted",
                    "message": "Capture triggered asynchronously",
                },
            )
            return

        try:
            job = self.server.pipeline.capture_and_upload(
                adapter_override=adapter,
                duration_override=duration,
                note=note,
            )
        except ConfigError as exc:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": str(exc), "capture_ok": False, "upload_ok": False},
            )
            return
        except (AdapterUnavailableError, CaptureError, MediaValidationError, QueueError, Exception) as exc:
            logger.exception("Capture trigger failed")
            self._send_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error": str(exc), "capture_ok": False, "upload_ok": False},
            )
            return

        upload_ok = job.status == "uploaded"
        status_code = HTTPStatus.CREATED if upload_ok else HTTPStatus.ACCEPTED
        self._send_json(
            status_code,
            {
                "job": job.to_dict(),
                "capture_ok": True,
                "upload_ok": upload_ok,
            },
        )

    def _handle_retry(self, body: dict[str, Any]) -> None:
        include_failed = False
        if "include_failed" in body and body["include_failed"] is not None:
            raw_inc = body["include_failed"]
            if not isinstance(raw_inc, bool):
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "'include_failed' must be a boolean"},
                )
                return
            include_failed = raw_inc

        job_id: str | None = None
        if "job_id" in body and body["job_id"] is not None:
            raw_id = body["job_id"]
            if not isinstance(raw_id, str) or not raw_id.strip():
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "'job_id' must be a non-empty string"},
                )
                return
            job_id = raw_id.strip()

        try:
            summary = self.server.pipeline.retry_pending(
                include_failed=include_failed,
                job_id=job_id,
            )
        except QueueError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
            return
        except ConfigError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return

        self._send_json(HTTPStatus.OK, dataclasses.asdict(summary))


class LivecamHTTPServer(ThreadingHTTPServer):
    """Threaded HTTP trigger server with startup recovery and periodic background retry."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        config: AppConfig,
        pipeline: LivecamPipeline | None = None,
    ) -> None:
        self.config = config
        self._owns_pipeline = pipeline is None
        self.pipeline = pipeline if pipeline is not None else LivecamPipeline(config)
        self._stop_event = threading.Event()
        self._closed = False
        self._retry_thread: threading.Thread | None = None

        try:
            with flock_guard(self.pipeline.upload_lock_path):
                recovered = self.pipeline.queue.recover_interrupted()
                if recovered:
                    logger.info("Recovered %d interrupted upload(s) on server startup", recovered)

            super().__init__((config.server.host, config.server.port), _LivecamRequestHandler)
        except Exception:
            if self._owns_pipeline:
                self.pipeline.close()
            raise

        if config.server.retry_interval_seconds > 0:
            self._retry_thread = threading.Thread(
                target=self._retry_loop,
                daemon=True,
                name="tesla-livecam-retry-loop",
            )
            self._retry_thread.start()

    def _run_async_trigger(
        self,
        adapter: str | None,
        duration: int | None,
        note: str | None,
    ) -> None:
        try:
            self.pipeline.capture_and_upload(
                adapter_override=adapter,
                duration_override=duration,
                note=note,
            )
        except Exception as exc:
            logger.exception("Async capture trigger failed")
            send_notification(
                self.config.general.notify,
                "Tesla Live-Cam Capture Failed",
                str(exc) or exc.__class__.__name__,
                urgency="critical",
            )

    def _retry_loop(self) -> None:
        interval = float(self.config.server.retry_interval_seconds)
        while not self._stop_event.wait(interval):
            try:
                self.pipeline.retry_pending()
            except Exception:
                logger.exception("Periodic background retry failed")

    def _join_retry_thread(self) -> None:
        if self._retry_thread is not None and self._retry_thread.is_alive():
            self._retry_thread.join(timeout=5.0)

    def shutdown(self) -> None:
        self._stop_event.set()
        super().shutdown()
        self._join_retry_thread()

    def server_close(self) -> None:
        self._stop_event.set()
        if not self._closed:
            self._closed = True
            super().server_close()
            self._join_retry_thread()
            if self._owns_pipeline:
                self.pipeline.close()

    def close(self) -> None:
        self.server_close()


def run_server(config: AppConfig, pipeline: LivecamPipeline | None = None) -> None:
    """Run LivecamHTTPServer until interrupted via KeyboardInterrupt or SIGTERM."""
    server = LivecamHTTPServer(config, pipeline=pipeline)
    prev_sigterm = None
    in_main_thread = threading.current_thread() is threading.main_thread()

    if in_main_thread:
        def _handle_sigterm(signum: int, frame: Any) -> None:
            threading.Thread(target=server.shutdown, daemon=True).start()

        prev_sigterm = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, _handle_sigterm)

    try:
        logger.info(
            "tesla-livecam HTTP server listening on http://%s:%d",
            server.server_address[0],
            server.server_address[1],
        )
        server.serve_forever()
    except KeyboardInterrupt:
        logger.info("Shutting down tesla-livecam HTTP server")
    finally:
        if in_main_thread and prev_sigterm is not None:
            signal.signal(signal.SIGTERM, prev_sigterm)
        server.close()
