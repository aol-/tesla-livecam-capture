"""Local HTTP trigger, One-Tap Web Control Deck, and Range media server for tesla-livecam."""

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
from pathlib import Path
from typing import Any

from tesla_livecam import __version__
from tesla_livecam.config import AppConfig
from tesla_livecam.doctor import evaluate_prerequisites
from tesla_livecam.errors import (
    AdapterUnavailableError,
    CaptureError,
    ConfigError,
    MediaValidationError,
    QueueError,
)
from tesla_livecam.models import (
    CAMERA_ANGLE_PRESETS,
    VALID_JOB_STATUSES,
    normalize_camera_name,
)
from tesla_livecam.notify import send_notification
from tesla_livecam.pipeline import LivecamPipeline
from tesla_livecam.queue import flock_guard
from tesla_livecam.reminders import check_and_notify_prerequisites

logger = logging.getLogger(__name__)

MAX_POST_BODY_BYTES = 65536
MEDIA_CHUNK_BYTES = 65536
VALID_CAPTURE_ADAPTERS = ("adb", "stream", "command", "fixture")

_MANIFEST_PAYLOAD: dict[str, Any] = {
    "name": "Tesla Live-Cam Studio",
    "short_name": "Live-Cam",
    "start_url": "/",
    "display": "standalone",
    "background_color": "#0b0f14",
    "theme_color": "#e82127",
}


def _render_web_ui_html() -> str:
    camera_options = "\n".join(
        f'              <option value="{cam}">{cam}</option>'
        for cam in CAMERA_ANGLE_PRESETS
    )
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="theme-color" content="#e82127">
  <link rel="manifest" href="/manifest.webmanifest">
  <title>Tesla Live-Cam Studio</title>
  <style>
    :root {{
      --bg: #0b0f14;
      --panel: #131a22;
      --panel-2: #1a232e;
      --border: #263342;
      --text: #eef3f8;
      --muted: #93a4b8;
      --accent: #e82127;
      --accent-hover: #ff3339;
      --ok: #1f9d55;
      --warn: #d97706;
      --err: #dc2626;
      --radius: 14px;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.45;
      padding: 16px;
    }}
    .container {{
      max-width: 820px;
      margin: 0 auto;
      display: grid;
      gap: 16px;
    }}
    .header {{
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
    }}
    .title-wrap h1 {{
      margin: 0;
      font-size: 1.35rem;
      letter-spacing: -0.01em;
    }}
    .subtitle {{
      margin: 2px 0 0;
      font-size: 0.85rem;
      color: var(--muted);
    }}
    .pill {{
      display: inline-flex;
      align-items: center;
      gap: 6px;
      padding: 6px 12px;
      border-radius: 999px;
      font-size: 0.82rem;
      font-weight: 600;
      border: 1px solid var(--border);
      background: var(--panel);
    }}
    .pill.ok {{ border-color: rgba(31, 157, 85, 0.5); color: #7ae5a6; background: rgba(31, 157, 85, 0.14); }}
    .pill.warn {{ border-color: rgba(217, 119, 6, 0.55); color: #fbbf24; background: rgba(217, 119, 6, 0.14); }}
    .card {{
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: var(--radius);
      padding: 16px;
    }}
    .banner-warn {{
      border-color: rgba(217, 119, 6, 0.6);
      background: rgba(217, 119, 6, 0.11);
    }}
    .banner-warn h2 {{
      margin: 0 0 8px;
      font-size: 0.95rem;
      color: #fbbf24;
    }}
    .banner-warn ul {{
      margin: 0;
      padding-left: 18px;
      font-size: 0.88rem;
      color: #fde68a;
    }}
    .capture-btn {{
      width: 100%;
      border: none;
      border-radius: 12px;
      padding: 18px 20px;
      font-size: 1.12rem;
      font-weight: 700;
      color: #fff;
      background: var(--accent);
      cursor: pointer;
      transition: background 0.15s ease, transform 0.05s ease;
    }}
    .capture-btn:hover:not(:disabled) {{ background: var(--accent-hover); }}
    .capture-btn:active:not(:disabled) {{ transform: scale(0.99); }}
    .capture-btn:disabled {{ opacity: 0.65; cursor: wait; }}
    .presets {{
      display: grid;
      grid-template-columns: repeat(4, 1fr);
      gap: 8px;
      margin-top: 12px;
    }}
    .preset-btn {{
      padding: 10px 8px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--panel-2);
      color: var(--text);
      font-weight: 600;
      font-size: 0.92rem;
      cursor: pointer;
    }}
    .preset-btn.active {{
      border-color: var(--accent);
      background: rgba(232, 33, 39, 0.18);
      color: #fff;
    }}
    .form-grid {{
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 10px;
      margin-top: 12px;
    }}
    @media (max-width: 600px) {{
      .form-grid {{ grid-template-columns: 1fr; }}
    }}
    label.field {{
      display: grid;
      gap: 5px;
      font-size: 0.82rem;
      color: var(--muted);
    }}
    input, select {{
      width: 100%;
      padding: 10px 12px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--panel-2);
      color: var(--text);
      font-size: 0.95rem;
    }}
    .action-status {{
      margin-top: 10px;
      font-size: 0.88rem;
      min-height: 1.2em;
      color: var(--muted);
    }}
    .action-status.ok {{ color: #7ae5a6; }}
    .action-status.err {{ color: #fca5a5; }}
    .queue-bar {{
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
    }}
    .counts {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
    }}
    .count-chip {{
      padding: 4px 10px;
      border-radius: 999px;
      background: var(--panel-2);
      border: 1px solid var(--border);
      font-size: 0.8rem;
      color: var(--muted);
    }}
    .retry-btn {{
      padding: 8px 14px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--panel-2);
      color: var(--text);
      font-weight: 600;
      cursor: pointer;
    }}
    .retry-btn:hover:not(:disabled) {{ border-color: var(--accent); }}
    .jobs-list {{
      display: grid;
      gap: 12px;
    }}
    .job-card {{
      background: var(--panel-2);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 12px;
      display: grid;
      gap: 8px;
    }}
    .job-top {{
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 8px;
    }}
    .job-name {{
      font-weight: 600;
      font-size: 0.92rem;
      word-break: break-all;
    }}
    .badges {{
      display: flex;
      flex-wrap: wrap;
      gap: 6px;
    }}
    .badge {{
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 0.75rem;
      background: var(--panel);
      border: 1px solid var(--border);
      color: var(--muted);
    }}
    .badge.uploaded {{ color: #7ae5a6; border-color: rgba(31, 157, 85, 0.45); }}
    .badge.pending_retry {{ color: #fbbf24; border-color: rgba(217, 119, 6, 0.45); }}
    .badge.failed {{ color: #fca5a5; border-color: rgba(220, 38, 38, 0.45); }}
    .job-meta {{
      font-size: 0.82rem;
      color: var(--muted);
      word-break: break-word;
    }}
    video.preview {{
      width: 100%;
      max-height: 360px;
      border-radius: 10px;
      background: #000;
    }}
    .empty {{
      color: var(--muted);
      font-size: 0.9rem;
      text-align: center;
      padding: 14px 0;
    }}
  </style>
</head>
<body>
  <main class="container">
    <header class="header">
      <div class="title-wrap">
        <h1>Tesla Live-Cam Studio</h1>
        <p class="subtitle">One-Tap 2026 Model Y Capture &amp; NLE Auto-Upload</p>
      </div>
      <div id="readiness-pill" class="pill">Checking readiness...</div>
    </header>

    <section id="readiness-banner" class="card banner-warn" hidden>
      <h2>Setup Prerequisites Pending</h2>
      <ul id="readiness-issues"></ul>
    </section>

    <section class="card">
      <button id="capture-btn" class="capture-btn" type="button">Capture Live-Cam Now</button>

      <div class="presets" role="group" aria-label="Capture duration presets">
        <button class="preset-btn active" type="button" data-duration="15">15s</button>
        <button class="preset-btn" type="button" data-duration="30">30s</button>
        <button class="preset-btn" type="button" data-duration="60">60s</button>
        <button class="preset-btn" type="button" data-duration="180">180s</button>
      </div>

      <div class="form-grid">
        <label class="field">
          <span>Camera Angle</span>
          <select id="camera-select">
{camera_options}
          </select>
        </label>
        <label class="field">
          <span>Scene Note (optional)</span>
          <input id="note-input" type="text" maxlength="240" placeholder="e.g. parking lot sentry check">
        </label>
      </div>

      <div class="form-grid">
        <label class="field" style="grid-column: 1 / -1;">
          <span id="token-label">Bearer Token (optional; stored in sessionStorage)</span>
          <input id="token-input" type="password" autocomplete="off" placeholder="Enter server.auth_token if enabled">
        </label>
      </div>

      <div id="action-status" class="action-status" role="status"></div>
    </section>

    <section class="card">
      <div class="queue-bar">
        <div id="queue-counts" class="counts"></div>
        <button id="retry-btn" class="retry-btn" type="button">Retry Pending</button>
      </div>
    </section>

    <section class="card">
      <div id="jobs-list" class="jobs-list">
        <div class="empty">Loading recent captures...</div>
      </div>
    </section>
  </main>

  <script>
    (() => {{
      const TOKEN_KEY = "tesla_livecam_token";
      let selectedDuration = 15;

      const captureBtn = document.getElementById("capture-btn");
      const retryBtn = document.getElementById("retry-btn");
      const cameraSelect = document.getElementById("camera-select");
      const noteInput = document.getElementById("note-input");
      const tokenInput = document.getElementById("token-input");
      const tokenLabel = document.getElementById("token-label");
      const actionStatus = document.getElementById("action-status");
      const readinessPill = document.getElementById("readiness-pill");
      const readinessBanner = document.getElementById("readiness-banner");
      const readinessIssues = document.getElementById("readiness-issues");
      const queueCountsEl = document.getElementById("queue-counts");
      const jobsListEl = document.getElementById("jobs-list");
      const presetButtons = Array.from(document.querySelectorAll(".preset-btn"));

      try {{
        const savedToken = window.sessionStorage.getItem(TOKEN_KEY) || "";
        if (savedToken) {{
          tokenInput.value = savedToken;
        }}
      }} catch (_err) {{}}

      function getToken() {{
        return (tokenInput.value || "").trim();
      }}

      tokenInput.addEventListener("input", () => {{
        try {{
          const val = getToken();
          if (val) {{
            window.sessionStorage.setItem(TOKEN_KEY, val);
          }} else {{
            window.sessionStorage.removeItem(TOKEN_KEY);
          }}
        }} catch (_err) {{}}
        refreshJobs();
      }});

      presetButtons.forEach((btn) => {{
        btn.addEventListener("click", () => {{
          const val = Number(btn.getAttribute("data-duration"));
          if (Number.isFinite(val) && val > 0) {{
            selectedDuration = val;
            presetButtons.forEach((b) => b.classList.toggle("active", b === btn));
          }}
        }});
      }});

      function setStatus(message, kind) {{
        actionStatus.textContent = message;
        actionStatus.className = "action-status" + (kind ? " " + kind : "");
      }}

      function clearChildren(el) {{
        while (el.firstChild) {{
          el.removeChild(el.firstChild);
        }}
      }}

      function makeBadge(text, extraClass) {{
        const span = document.createElement("span");
        span.className = extraClass ? "badge " + extraClass : "badge";
        span.textContent = text;
        return span;
      }}

      function buildAuthHeaders() {{
        const headers = {{ "Content-Type": "application/json" }};
        const token = getToken();
        if (token) {{
          headers["Authorization"] = "Bearer " + token;
        }}
        return headers;
      }}

      function buildMediaUrl(jobId) {{
        const base = "/media/" + encodeURIComponent(jobId);
        const token = getToken();
        if (token) {{
          return base + "?token=" + encodeURIComponent(token);
        }}
        return base;
      }}

      async function refreshHealth() {{
        try {{
          const resp = await fetch("/health", {{ cache: "no-store" }});
          if (!resp.ok) return;
          const data = await resp.json();
          if (data.auth_required) {{
            tokenLabel.textContent = "Bearer Token (required by server; stored in sessionStorage)";
          }} else {{
            tokenLabel.textContent = "Bearer Token (optional; stored in sessionStorage)";
          }}
          renderQueueCounts(data.queue_counts || {{}});
        }} catch (_err) {{}}
      }}

      async function refreshReadiness() {{
        try {{
          const resp = await fetch("/readiness", {{ cache: "no-store" }});
          if (!resp.ok) return;
          const data = await resp.json();
          clearChildren(readinessIssues);
          if (data.ready) {{
            readinessPill.className = "pill ok";
            readinessPill.textContent = "Ready (" + (data.adapter || "?") + " -> " + (data.backend || "?") + ")";
            readinessBanner.hidden = true;
          }} else {{
            readinessPill.className = "pill warn";
            readinessPill.textContent = "Setup Pending (" + (data.adapter || "?") + ")";
            const issues = Array.isArray(data.issues) ? data.issues : [];
            issues.forEach((issue) => {{
              const li = document.createElement("li");
              li.textContent = String(issue);
              readinessIssues.appendChild(li);
            }});
            readinessBanner.hidden = issues.length === 0;
          }}
        }} catch (_err) {{
          readinessPill.className = "pill warn";
          readinessPill.textContent = "Server unreachable";
        }}
      }}

      function renderQueueCounts(counts) {{
        clearChildren(queueCountsEl);
        const keys = Object.keys(counts).sort();
        if (keys.length === 0) {{
          queueCountsEl.appendChild(makeBadge("queue empty"));
          return;
        }}
        keys.forEach((key) => {{
          const chip = document.createElement("span");
          chip.className = "count-chip";
          chip.textContent = key + ": " + String(counts[key]);
          queueCountsEl.appendChild(chip);
        }});
      }}

      function renderJobs(jobs) {{
        clearChildren(jobsListEl);
        if (!Array.isArray(jobs) || jobs.length === 0) {{
          const empty = document.createElement("div");
          empty.className = "empty";
          empty.textContent = "No captures yet. Tap Capture Live-Cam Now above.";
          jobsListEl.appendChild(empty);
          return;
        }}

        jobs.forEach((job) => {{
          const card = document.createElement("article");
          card.className = "job-card";

          const top = document.createElement("div");
          top.className = "job-top";

          const name = document.createElement("div");
          name.className = "job-name";
          name.textContent = String(job.filename || job.id || "recording");
          top.appendChild(name);

          const badges = document.createElement("div");
          badges.className = "badges";
          badges.appendChild(makeBadge(String(job.status || "unknown"), String(job.status || "")));
          badges.appendChild(makeBadge("cam:" + String(job.camera || "all")));
          if (typeof job.duration_seconds === "number") {{
            badges.appendChild(makeBadge(job.duration_seconds.toFixed(1) + "s"));
          }}
          top.appendChild(badges);
          card.appendChild(top);

          if (job.note) {{
            const noteLine = document.createElement("div");
            noteLine.className = "job-meta";
            noteLine.textContent = "Note: " + String(job.note);
            card.appendChild(noteLine);
          }}
          if (job.remote_uri) {{
            const uriLine = document.createElement("div");
            uriLine.className = "job-meta";
            uriLine.textContent = "Uploaded: " + String(job.remote_uri);
            card.appendChild(uriLine);
          }}
          if (job.last_error) {{
            const errLine = document.createElement("div");
            errLine.className = "job-meta";
            errLine.textContent = "Last error: " + String(job.last_error);
            card.appendChild(errLine);
          }}

          const video = document.createElement("video");
          video.className = "preview";
          video.controls = true;
          video.playsInline = true;
          video.preload = "metadata";
          video.src = buildMediaUrl(String(job.id || ""));
          card.appendChild(video);

          jobsListEl.appendChild(card);
        }});
      }}

      async function refreshJobs() {{
        try {{
          const resp = await fetch("/jobs?limit=20", {{ cache: "no-store" }});
          if (!resp.ok) return;
          const data = await resp.json();
          renderJobs(data.jobs || []);
        }} catch (_err) {{}}
      }}

      captureBtn.addEventListener("click", async () => {{
        captureBtn.disabled = true;
        setStatus("Capturing " + selectedDuration + "s (" + cameraSelect.value + ")...", "");
        try {{
          const payload = {{
            duration: selectedDuration,
            camera: cameraSelect.value,
          }};
          const noteVal = (noteInput.value || "").trim();
          if (noteVal) {{
            payload.note = noteVal;
          }}
          const resp = await fetch("/trigger", {{
            method: "POST",
            headers: buildAuthHeaders(),
            body: JSON.stringify(payload),
          }});
          const data = await resp.json().catch(() => ({{}}));
          if (!resp.ok) {{
            setStatus("Trigger failed (" + resp.status + "): " + (data.error || "Unknown error"), "err");
          }} else if (data.upload_ok) {{
            setStatus("Captured & uploaded: " + ((data.job && data.job.filename) || "ok"), "ok");
          }} else {{
            setStatus("Captured locally (upload queued): " + ((data.job && data.job.filename) || "pending_retry"), "");
          }}
        }} catch (err) {{
          setStatus("Request error: " + String(err), "err");
        }} finally {{
          captureBtn.disabled = false;
          await Promise.all([refreshHealth(), refreshReadiness(), refreshJobs()]);
        }}
      }});

      retryBtn.addEventListener("click", async () => {{
        retryBtn.disabled = true;
        setStatus("Retrying pending uploads...", "");
        try {{
          const resp = await fetch("/retry", {{
            method: "POST",
            headers: buildAuthHeaders(),
            body: JSON.stringify({{}}),
          }});
          const data = await resp.json().catch(() => ({{}}));
          if (!resp.ok) {{
            setStatus("Retry failed (" + resp.status + "): " + (data.error || "Unknown error"), "err");
          }} else {{
            setStatus(
              "Retry done: checked=" + (data.checked || 0) +
              ", succeeded=" + (data.succeeded || 0) +
              ", requeued=" + (data.requeued || 0) +
              ", failed=" + (data.failed || 0),
              data.failed ? "err" : "ok"
            );
          }}
        }} catch (err) {{
          setStatus("Retry request error: " + String(err), "err");
        }} finally {{
          retryBtn.disabled = false;
          await Promise.all([refreshHealth(), refreshJobs()]);
        }}
      }});

      Promise.all([refreshHealth(), refreshReadiness(), refreshJobs()]);
    }})();
  </script>
</body>
</html>
"""


class _PayloadTooLargeError(Exception):
    """Raised when an HTTP request body exceeds MAX_POST_BODY_BYTES."""


class _BadRequestError(Exception):
    """Raised when an HTTP request body or parameter is malformed."""

    def __init__(self, message: str, *, close_connection: bool = False) -> None:
        super().__init__(message)
        self.close_connection = close_connection


class _RangeNotSatisfiableError(Exception):
    """Raised when an HTTP Range header is invalid or unsatisfiable."""


def _parse_byte_range(range_header: str, file_size: int) -> tuple[int, int]:
    """Parse a single HTTP Range: bytes=... header into inclusive (start, end)."""
    if file_size <= 0:
        raise _RangeNotSatisfiableError("Cannot satisfy range on empty file")

    raw = range_header.strip()
    if len(raw) < 6 or raw[:6].lower() != "bytes=":
        raise _RangeNotSatisfiableError("Range unit must be bytes")

    spec = raw[6:].strip()
    if not spec or "," in spec or "-" not in spec:
        raise _RangeNotSatisfiableError("Malformed or multi-range Range header")

    start_str, end_str = spec.split("-", 1)
    start_str = start_str.strip()
    end_str = end_str.strip()

    if not start_str and not end_str:
        raise _RangeNotSatisfiableError("Empty Range bounds")

    if not start_str:
        if not end_str.isdigit():
            raise _RangeNotSatisfiableError("Invalid suffix byte length")
        suffix = int(end_str)
        if suffix <= 0:
            raise _RangeNotSatisfiableError("Suffix byte length must be > 0")
        start = max(0, file_size - suffix)
        end = file_size - 1
        return start, end

    if not start_str.isdigit():
        raise _RangeNotSatisfiableError("Invalid Range start offset")
    start = int(start_str)
    if start >= file_size:
        raise _RangeNotSatisfiableError("Range start beyond EOF")

    if not end_str:
        return start, file_size - 1

    if not end_str.isdigit():
        raise _RangeNotSatisfiableError("Invalid Range end offset")
    end = int(end_str)
    if start > end:
        raise _RangeNotSatisfiableError("Range start > end")

    return start, min(end, file_size - 1)


class _LivecamRequestHandler(BaseHTTPRequestHandler):
    """HTTP request handler for LivecamHTTPServer."""

    protocol_version = "HTTP/1.1"
    server: LivecamHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        logger.debug("HTTP %s - %s", self.address_string(), format % args)

    def _send_bytes(
        self,
        status_code: int,
        content_type: str,
        body: bytes,
        extra_headers: dict[str, str] | None = None,
        close_connection: bool = False,
        head_only: bool = False,
    ) -> None:
        if close_connection:
            self.close_connection = True
        self.send_response(status_code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        if not extra_headers or "Cache-Control" not in extra_headers:
            self.send_header("Cache-Control", "no-store")
        if close_connection:
            self.send_header("Connection", "close")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        if not head_only and body:
            self.wfile.write(body)

    def _send_json(
        self,
        status_code: int,
        payload: dict[str, Any],
        extra_headers: dict[str, str] | None = None,
        close_connection: bool = False,
        head_only: bool = False,
    ) -> None:
        body = json.dumps(payload).encode("utf-8")
        self._send_bytes(
            status_code,
            "application/json; charset=utf-8",
            body,
            extra_headers=extra_headers,
            close_connection=close_connection,
            head_only=head_only,
        )

    def _extract_header_token(self) -> str | None:
        auth_header = self.headers.get("Authorization", "")
        if auth_header:
            parts = auth_header.split(None, 1)
            if len(parts) == 2 and parts[0].lower() == "bearer":
                return parts[1]

        token_header = self.headers.get("X-Tesla-Livecam-Token", "")
        if token_header:
            return token_header
        return None

    def _check_auth(self) -> bool:
        expected = self.server.config.server.auth_token
        if not expected:
            return True

        candidate = self._extract_header_token()
        if candidate is not None and hmac.compare_digest(candidate, expected):
            return True

        self._send_json(
            HTTPStatus.UNAUTHORIZED,
            {"error": "Unauthorized"},
            extra_headers={"WWW-Authenticate": "Bearer"},
            close_connection=True,
        )
        return False

    def _check_media_auth(self, query_string: str, *, head_only: bool = False) -> bool:
        expected = self.server.config.server.auth_token
        if not expected:
            return True

        header_candidate = self._extract_header_token()
        if header_candidate is not None and hmac.compare_digest(header_candidate, expected):
            return True

        query = urllib.parse.parse_qs(query_string, keep_blank_values=False)
        token_values = query.get("token")
        if token_values and hmac.compare_digest(token_values[0], expected):
            return True

        self._send_json(
            HTTPStatus.UNAUTHORIZED,
            {"error": "Unauthorized"},
            extra_headers={"WWW-Authenticate": "Bearer"},
            close_connection=True,
            head_only=head_only,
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

    def do_HEAD(self) -> None:
        self._handle_get_or_head(head_only=True)

    def do_GET(self) -> None:
        self._handle_get_or_head(head_only=False)

    def _handle_get_or_head(self, *, head_only: bool) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        if path == "/":
            html_bytes = _render_web_ui_html().encode("utf-8")
            self._send_bytes(
                HTTPStatus.OK,
                "text/html; charset=utf-8",
                html_bytes,
                extra_headers={
                    "Cache-Control": "no-store",
                    "Referrer-Policy": "no-referrer",
                },
                head_only=head_only,
            )
            return

        if path == "/manifest.webmanifest":
            manifest_bytes = json.dumps(_MANIFEST_PAYLOAD, indent=2).encode("utf-8")
            self._send_bytes(
                HTTPStatus.OK,
                "application/manifest+json; charset=utf-8",
                manifest_bytes,
                head_only=head_only,
            )
            return

        if path == "/readiness":
            issues = evaluate_prerequisites(self.server.config)
            self._send_json(
                HTTPStatus.OK,
                {
                    "ready": len(issues) == 0,
                    "issues": issues,
                    "adapter": self.server.config.capture.adapter,
                    "backend": self.server.config.storage.backend,
                },
                head_only=head_only,
            )
            return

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
                    "auth_required": bool(self.server.config.server.auth_token),
                },
                head_only=head_only,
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
                        head_only=head_only,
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
                        head_only=head_only,
                    )
                    return
                if limit < 1 or limit > 500:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "limit must be between 1 and 500"},
                        head_only=head_only,
                    )
                    return

            jobs = self.server.pipeline.queue.list_jobs(status=status_filter, limit=limit)
            self._send_json(
                HTTPStatus.OK,
                {"jobs": [job.to_dict() for job in jobs]},
                head_only=head_only,
            )
            return

        if path.startswith("/jobs/"):
            raw_job_id = path[len("/jobs/"):]
            job_id = urllib.parse.unquote(raw_job_id).strip("/")
            if not job_id or "/" in job_id:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"}, head_only=head_only)
                return
            job = self.server.pipeline.queue.get_job(job_id)
            if job is None:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"}, head_only=head_only)
                return
            self._send_json(HTTPStatus.OK, {"job": job.to_dict()}, head_only=head_only)
            return

        if path.startswith("/media/"):
            if not self._check_media_auth(parsed.query, head_only=head_only):
                return
            raw_job_id = path[len("/media/"):]
            job_id = urllib.parse.unquote(raw_job_id).strip("/")
            if not job_id or "/" in job_id:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"}, head_only=head_only)
                return
            self._handle_media(job_id, head_only=head_only)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"}, head_only=head_only)

    def _handle_media(self, job_id: str, *, head_only: bool) -> None:
        job = self.server.pipeline.queue.get_job(job_id)
        if job is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"}, head_only=head_only)
            return

        if not job.local_path or not str(job.local_path).strip():
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"}, head_only=head_only)
            return

        recordings_root = Path(self.server.config.general.recordings_dir).expanduser().resolve()
        state_root = Path(self.server.config.general.state_dir).expanduser().resolve()
        try:
            media_path = Path(job.local_path).resolve()
        except OSError:
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"}, head_only=head_only)
            return

        in_allowed_root = media_path.is_relative_to(recordings_root) or media_path.is_relative_to(state_root)
        if media_path.suffix.lower() != ".mp4" or not in_allowed_root:
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"}, head_only=head_only)
            return

        if not media_path.is_file():
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Media file not found"}, head_only=head_only)
            return

        try:
            file_size = media_path.stat().st_size
        except OSError:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Media file not found"}, head_only=head_only)
            return

        range_header = self.headers.get("Range")
        if range_header is not None and range_header.strip():
            try:
                start, end = _parse_byte_range(range_header, file_size)
            except _RangeNotSatisfiableError:
                self._send_json(
                    HTTPStatus.REQUESTED_RANGE_NOT_SATISFIABLE,
                    {"error": "Range Not Satisfiable"},
                    extra_headers={
                        "Accept-Ranges": "bytes",
                        "Content-Range": f"bytes */{file_size}",
                        "Cache-Control": "private, no-store",
                        "X-Content-Type-Options": "nosniff",
                    },
                    head_only=head_only,
                )
                return

            length = end - start + 1
            self.send_response(HTTPStatus.PARTIAL_CONTENT)
            self.send_header("Content-Type", "video/mp4")
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Cache-Control", "private, no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Range", f"bytes {start}-{end}/{file_size}")
            self.send_header("Content-Length", str(length))
            self.end_headers()
            if not head_only:
                self._stream_file_slice(media_path, start, length)
            return

        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "video/mp4")
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Cache-Control", "private, no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Length", str(file_size))
        self.end_headers()
        if not head_only:
            self._stream_file_slice(media_path, 0, file_size)

    def _stream_file_slice(self, media_path: Path, offset: int, remaining: int) -> None:
        try:
            with media_path.open("rb") as fh:
                if offset > 0:
                    fh.seek(offset)
                bytes_left = remaining
                while bytes_left > 0:
                    chunk = fh.read(min(MEDIA_CHUNK_BYTES, bytes_left))
                    if not chunk:
                        break
                    self.wfile.write(chunk)
                    bytes_left -= len(chunk)
        except (BrokenPipeError, ConnectionResetError):
            logger.debug("Client disconnected while streaming %s", media_path.name)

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

        camera: str | None = None
        if "camera" in body and body["camera"] is not None:
            try:
                camera = normalize_camera_name(body["camera"])
            except ConfigError as exc:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "error": str(exc),
                        "capture_ok": False,
                        "upload_ok": False,
                    },
                )
                return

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
                args=(adapter, duration, note, camera),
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
                camera=camera,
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
        camera: str | None = None,
    ) -> None:
        try:
            self.pipeline.capture_and_upload(
                adapter_override=adapter,
                duration_override=duration,
                note=note,
                camera=camera,
            )
        except Exception as exc:
            logger.exception("Async capture trigger failed")
            send_notification(
                self.config.general.notify,
                "Tesla Live-Cam Capture Failed",
                str(exc) or exc.__class__.__name__,
                urgency="critical",
            )

    def _run_prereq_check_safe(self) -> None:
        try:
            check_and_notify_prerequisites(self.config)
        except Exception:
            logger.exception("Prerequisite reminder check failed")

    def _retry_loop(self) -> None:
        interval = float(self.config.server.retry_interval_seconds)
        self._run_prereq_check_safe()
        while not self._stop_event.wait(interval):
            try:
                self.pipeline.retry_pending()
            except Exception:
                logger.exception("Periodic background retry failed")
            self._run_prereq_check_safe()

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
