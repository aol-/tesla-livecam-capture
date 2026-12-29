"""Local HTTP trigger, 6-Camera Synchronized Web Studio, deferred-Wi-Fi streaming ingest,
lossless In/Out trimmer, and Range media server for tesla-livecam.
"""

from __future__ import annotations

import dataclasses
import hmac
import json
import logging
import signal
import sys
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
    IngestError,
    MediaValidationError,
    QueueError,
)
from tesla_livecam.ingest import (
    MAX_INGEST_BYTES,
    IngestTooLargeError,
    get_event_payload,
    ingest_event_stream,
    list_events_payload,
    refresh_event_multicam_fcpxml,
    scan_inbox,
    trim_event_bundle,
    trim_single_job,
)
from tesla_livecam.models import (
    CAMERA_ANGLE_PRESETS,
    TESLA_USB_CAMERAS,
    VALID_JOB_STATUSES,
    normalize_camera_name,
    validate_event_id,
)
from tesla_livecam.notify import send_notification
from tesla_livecam.pipeline import LivecamPipeline
from tesla_livecam.queue import flock_guard
from tesla_livecam.reminders import check_and_notify_prerequisites

logger = logging.getLogger(__name__)

MAX_POST_BODY_BYTES = 65536
MEDIA_CHUNK_BYTES = 65536
INGEST_STREAM_CHUNK_BYTES = 65536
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
    usb_cams_json = json.dumps(list(TESLA_USB_CAMERAS))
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
      max-width: 1180px;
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
      font-size: 1.4rem;
      letter-spacing: -0.01em;
    }}
    .subtitle {{
      margin: 2px 0 0;
      font-size: 0.86rem;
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
    .section-head {{
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 10px;
      margin-bottom: 12px;
    }}
    .section-head h2 {{
      margin: 0;
      font-size: 1.08rem;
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
      padding: 16px 20px;
      font-size: 1.08rem;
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
    .preset-btn, .sec-btn {{
      padding: 9px 12px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--panel-2);
      color: var(--text);
      font-weight: 600;
      font-size: 0.88rem;
      cursor: pointer;
      text-decoration: none;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      gap: 6px;
    }}
    .preset-btn.active, .sec-btn.accent {{
      border-color: var(--accent);
      background: rgba(232, 33, 39, 0.2);
      color: #fff;
    }}
    .sec-btn:hover:not(:disabled) {{ border-color: var(--accent); }}
    .sec-btn:disabled {{ opacity: 0.55; cursor: not-allowed; }}
    .form-grid {{
      display: grid;
      grid-template-columns: 1fr 1fr;
      gap: 10px;
      margin-top: 12px;
    }}
    @media (max-width: 680px) {{
      .form-grid {{ grid-template-columns: 1fr; }}
    }}
    label.field {{
      display: grid;
      gap: 5px;
      font-size: 0.82rem;
      color: var(--muted);
    }}
    input[type="text"], input[type="password"], input[type="number"], select {{
      width: 100%;
      padding: 9px 12px;
      border-radius: 10px;
      border: 1px solid var(--border);
      background: var(--panel-2);
      color: var(--text);
      font-size: 0.94rem;
    }}
    .action-status {{
      margin-top: 10px;
      font-size: 0.88rem;
      min-height: 1.2em;
      color: var(--muted);
    }}
    .action-status.ok {{ color: #7ae5a6; }}
    .action-status.err {{ color: #fca5a5; }}
    .multicam-toolbar {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      align-items: center;
      margin-bottom: 12px;
    }}
    .multicam-toolbar select {{
      flex: 1 1 280px;
    }}
    .telemetry-hud {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      margin-bottom: 12px;
    }}
    .hud-chip {{
      padding: 4px 10px;
      border-radius: 999px;
      font-size: 0.78rem;
      font-weight: 600;
      background: var(--panel-2);
      border: 1px solid var(--border);
      color: var(--text);
    }}
    .hud-chip.sei {{
      border-color: rgba(31, 157, 85, 0.55);
      color: #86efac;
      background: rgba(31, 157, 85, 0.13);
    }}
    .multicam-grid {{
      display: grid;
      grid-template-columns: repeat(3, 1fr);
      gap: 10px;
    }}
    @media (max-width: 920px) {{
      .multicam-grid {{ grid-template-columns: repeat(2, 1fr); }}
    }}
    @media (max-width: 560px) {{
      .multicam-grid {{ grid-template-columns: 1fr; }}
    }}
    .multicam-grid.solo-mode {{
      grid-template-columns: 1fr;
    }}
    .cam-tile {{
      position: relative;
      background: #05070a;
      border: 1px solid var(--border);
      border-radius: 11px;
      overflow: hidden;
      display: grid;
    }}
    .cam-tile.focused {{
      border-color: var(--accent);
    }}
    .cam-tile video {{
      width: 100%;
      aspect-ratio: 16 / 10;
      object-fit: contain;
      background: #000;
      display: block;
    }}
    .multicam-grid.solo-mode .cam-tile video {{
      max-height: 540px;
    }}
    .cam-label-bar {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      padding: 5px 9px;
      font-size: 0.76rem;
      background: rgba(19, 26, 34, 0.92);
      border-top: 1px solid var(--border);
      color: var(--muted);
    }}
    .cam-label-bar strong {{ color: var(--text); }}
    .transport-bar {{
      margin-top: 12px;
      padding: 12px;
      border-radius: 11px;
      background: var(--panel-2);
      border: 1px solid var(--border);
      display: grid;
      gap: 10px;
    }}
    .transport-controls {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px;
      align-items: center;
    }}
    .time-readout {{
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 0.88rem;
      color: var(--text);
      margin-left: auto;
    }}
    input[type="range"].scrubber {{
      width: 100%;
      accent-color: var(--accent);
      cursor: pointer;
    }}
    .trim-box {{
      margin-top: 12px;
      padding: 12px;
      border-radius: 11px;
      background: var(--panel-2);
      border: 1px solid var(--border);
      display: grid;
      gap: 10px;
    }}
    .trim-row {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      align-items: flex-end;
    }}
    .trim-row .field {{
      flex: 1 1 130px;
    }}
    .cam-checks {{
      display: flex;
      flex-wrap: wrap;
      gap: 10px;
      font-size: 0.82rem;
      color: var(--muted);
    }}
    .cam-checks label {{
      display: inline-flex;
      align-items: center;
      gap: 5px;
      cursor: pointer;
    }}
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
        <h1>Tesla Live-Cam &amp; 6-Camera USB Studio</h1>
        <p class="subtitle">2026 Model Y Lossless ~30s 6-Cam Sync, In/Out Trimmer, SEI Telemetry &amp; One-Tap Capture</p>
      </div>
      <div id="readiness-pill" class="pill">Checking readiness...</div>
    </header>

    <section id="readiness-banner" class="card banner-warn" hidden>
      <h2>Setup Prerequisites Pending</h2>
      <ul id="readiness-issues"></ul>
    </section>

    <section class="card" id="multicam-studio-card">
      <div class="section-head">
        <h2>6-Camera Synchronized USB Event Editor &amp; Lossless In/Out Trimmer</h2>
        <div style="display:flex; gap:8px; flex-wrap:wrap;">
          <button id="scan-inbox-btn" class="sec-btn" type="button">Scan Pixel Inbox</button>
          <button id="refresh-events-btn" class="sec-btn" type="button">Refresh Events</button>
        </div>
      </div>

      <div class="multicam-toolbar">
        <select id="event-select" aria-label="Select synced multi-camera event">
          <option value="">No synced 6-camera events yet (drop clips in inbox or PUT /ingest)</option>
        </select>
        <a id="event-fcpxml-link" class="sec-btn" href="#" hidden download>Download Multicam FCPXML</a>
      </div>

      <div id="event-telemetry-hud" class="telemetry-hud" hidden></div>

      <div id="multicam-grid" class="multicam-grid">
        <div class="empty" style="grid-column: 1 / -1;">
          Sync a ~30s 6-camera USB bundle from your Pixel 11 Pro (or open any capture below) to scrub all angles in sync and export lossless trims.
        </div>
      </div>

      <div id="transport-bar" class="transport-bar" hidden>
        <input id="master-scrubber" class="scrubber" type="range" min="0" max="30" step="0.02" value="0" aria-label="Timeline scrubber">
        <div class="transport-controls">
          <button id="play-pause-btn" class="sec-btn accent" type="button">Play All</button>
          <button id="step-back-gop-btn" class="sec-btn" type="button">-0.75s GOP</button>
          <button id="step-fwd-gop-btn" class="sec-btn" type="button">+0.75s GOP</button>
          <button id="solo-toggle-btn" class="sec-btn" type="button">Grid (All Cams)</button>
          <select id="speed-select" style="width:auto;" aria-label="Playback speed">
            <option value="0.5">0.5x</option>
            <option value="1" selected>1.0x</option>
            <option value="2">2.0x</option>
          </select>
          <span id="time-readout" class="time-readout">0.00s / 0.00s</span>
        </div>
      </div>

      <div id="trim-panel" class="trim-box" hidden>
        <div class="trim-row">
          <label class="field">
            <span>In Point (seconds)</span>
            <input id="trim-in-input" type="number" min="0" step="0.05" value="0">
          </label>
          <button id="set-in-btn" class="sec-btn" type="button">Set In [I]</button>
          <label class="field">
            <span>Out Point (seconds)</span>
            <input id="trim-out-input" type="number" min="0.1" step="0.05" value="30">
          </label>
          <button id="set-out-btn" class="sec-btn" type="button">Set Out [O]</button>
          <label class="field" style="flex: 2 1 200px;">
            <span>Trim Note (embedded into sidecar &amp; FCPXML)</span>
            <input id="trim-note-input" type="text" maxlength="240" placeholder="e.g. door ding highlight">
          </label>
        </div>
        <div id="trim-cam-checks" class="cam-checks"></div>
        <div style="display:flex; flex-wrap:wrap; gap:10px; align-items:center;">
          <button id="trim-export-btn" class="sec-btn accent" type="button">Export Lossless Trim (+faststart, SEI &amp; FCPXML)</button>
          <a id="trim-result-fcpxml" class="sec-btn" href="#" hidden download>Download Trimmed FCPXML</a>
          <span id="trim-status" class="action-status" style="margin-top:0;"></span>
        </div>
      </div>
    </section>

    <section class="card">
      <div class="section-head">
        <h2>One-Tap Live-Cam Capture Deck</h2>
      </div>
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
      const USB_CAM_ORDER = {usb_cams_json};
      let selectedDuration = 15;
      let eventsCache = [];
      let activeMode = null; // {{ type: "event", event: ... }} | {{ type: "job", job: ... }}
      let videoElements = [];
      let masterVideo = null;
      let focusedCam = null;
      let soloMode = false;
      let isScrubbing = false;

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

      const eventSelect = document.getElementById("event-select");
      const scanInboxBtn = document.getElementById("scan-inbox-btn");
      const refreshEventsBtn = document.getElementById("refresh-events-btn");
      const eventFcpxmlLink = document.getElementById("event-fcpxml-link");
      const telemetryHud = document.getElementById("event-telemetry-hud");
      const multicamGrid = document.getElementById("multicam-grid");
      const transportBar = document.getElementById("transport-bar");
      const masterScrubber = document.getElementById("master-scrubber");
      const playPauseBtn = document.getElementById("play-pause-btn");
      const stepBackGopBtn = document.getElementById("step-back-gop-btn");
      const stepFwdGopBtn = document.getElementById("step-fwd-gop-btn");
      const soloToggleBtn = document.getElementById("solo-toggle-btn");
      const speedSelect = document.getElementById("speed-select");
      const timeReadout = document.getElementById("time-readout");

      const trimPanel = document.getElementById("trim-panel");
      const trimInInput = document.getElementById("trim-in-input");
      const trimOutInput = document.getElementById("trim-out-input");
      const setInBtn = document.getElementById("set-in-btn");
      const setOutBtn = document.getElementById("set-out-btn");
      const trimNoteInput = document.getElementById("trim-note-input");
      const trimCamChecks = document.getElementById("trim-cam-checks");
      const trimExportBtn = document.getElementById("trim-export-btn");
      const trimResultFcpxml = document.getElementById("trim-result-fcpxml");
      const trimStatusEl = document.getElementById("trim-status");

      try {{
        const savedToken = window.sessionStorage.getItem(TOKEN_KEY) || "";
        if (savedToken) {{
          tokenInput.value = savedToken;
        }}
      }} catch (_err) {{}}

      function getToken() {{
        return (tokenInput.value || "").trim();
      }}

      function withTokenQuery(urlPath) {{
        const token = getToken();
        if (!token) return urlPath;
        const sep = urlPath.includes("?") ? "&" : "?";
        return urlPath + sep + "token=" + encodeURIComponent(token);
      }}

      let tokenDebounceTimer = null;
      function applyTokenRefresh() {{
        refreshJobs();
        if (activeMode && activeMode.type === "job" && activeMode.job) {{
          loadJobIntoStudio(activeMode.job);
          refreshEvents(true);
        }} else {{
          refreshEvents(true);
        }}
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
        if (tokenDebounceTimer) window.clearTimeout(tokenDebounceTimer);
        tokenDebounceTimer = window.setTimeout(applyTokenRefresh, 180);
      }});
      tokenInput.addEventListener("change", () => {{
        if (tokenDebounceTimer) window.clearTimeout(tokenDebounceTimer);
        applyTokenRefresh();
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

      function setTrimStatus(message, kind) {{
        trimStatusEl.textContent = message;
        trimStatusEl.className = "action-status" + (kind ? " " + kind : "");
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

      function makeHudChip(text, isSei) {{
        const span = document.createElement("span");
        span.className = isSei ? "hud-chip sei" : "hud-chip";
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
        return withTokenQuery("/media/" + encodeURIComponent(jobId));
      }}

      function syncAllVideos(targetTime) {{
        videoElements.forEach((item) => {{
          try {{
            if (Math.abs(item.video.currentTime - targetTime) > 0.08) {{
              item.video.currentTime = targetTime;
            }}
          }} catch (_err) {{}}
        }});
      }}

      function updateTimeReadout() {{
        if (!masterVideo) return;
        const cur = Number.isFinite(masterVideo.currentTime) ? masterVideo.currentTime : 0;
        const dur = Number.isFinite(masterVideo.duration) ? masterVideo.duration : Number(masterScrubber.max) || 0;
        if (!isScrubbing && dur > 0) {{
          masterScrubber.max = String(dur.toFixed(3));
          masterScrubber.value = String(cur);
        }}
        timeReadout.textContent = cur.toFixed(2) + "s / " + dur.toFixed(2) + "s";
      }}

      function applySoloView() {{
        multicamGrid.classList.toggle("solo-mode", soloMode);
        soloToggleBtn.textContent = soloMode ? "Show All 6 Cams" : "Solo Focused Cam";
        videoElements.forEach((item) => {{
          const isFocused = item.camera === focusedCam;
          item.tile.classList.toggle("focused", isFocused);
          item.tile.hidden = soloMode && !isFocused;
        }});
      }}

      function mountStudioVideos(items, durationHint, eventMeta, seiSummary, fcpxmlUrl) {{
        videoElements.forEach((item) => {{
          try {{ item.video.pause(); item.video.removeAttribute("src"); }} catch (_e) {{}}
        }});
        videoElements = [];
        masterVideo = null;
        clearChildren(multicamGrid);
        clearChildren(telemetryHud);
        clearChildren(trimCamChecks);
        trimResultFcpxml.hidden = true;
        setTrimStatus("", "");

        if (!items || items.length === 0) {{
          transportBar.hidden = true;
          trimPanel.hidden = true;
          telemetryHud.hidden = true;
          eventFcpxmlLink.hidden = true;
          const empty = document.createElement("div");
          empty.className = "empty";
          empty.style.gridColumn = "1 / -1";
          empty.textContent = "No camera streams in selection.";
          multicamGrid.appendChild(empty);
          return;
        }}

        if (fcpxmlUrl) {{
          eventFcpxmlLink.href = withTokenQuery(fcpxmlUrl);
          eventFcpxmlLink.hidden = false;
        }} else {{
          eventFcpxmlLink.hidden = true;
        }}

        // Render metadata & 0x424242 SEI Telemetry HUD
        if (eventMeta && typeof eventMeta === "object") {{
          if (eventMeta.timestamp) telemetryHud.appendChild(makeHudChip("Trigger: " + eventMeta.timestamp, false));
          const loc = [eventMeta.street, eventMeta.city].filter(Boolean).join(", ");
          if (loc) telemetryHud.appendChild(makeHudChip("Location: " + loc, false));
          if (eventMeta.reason) telemetryHud.appendChild(makeHudChip("Reason: " + eventMeta.reason, false));
        }}
        if (seiSummary && seiSummary.has_sei) {{
          telemetryHud.appendChild(makeHudChip("0x424242 SEI (" + seiSummary.sei_frame_count + "f)", true));
          if (typeof seiSummary.max_speed_mph === "number") {{
            telemetryHud.appendChild(makeHudChip("Peak: " + seiSummary.max_speed_mph.toFixed(1) + " mph", true));
          }}
          if (Array.isArray(seiSummary.gear_states) && seiSummary.gear_states.length) {{
            telemetryHud.appendChild(makeHudChip("Gear: " + seiSummary.gear_states.join("/"), true));
          }}
          if (Array.isArray(seiSummary.autopilot_states) && seiSummary.autopilot_states.length) {{
            telemetryHud.appendChild(makeHudChip("AP: " + seiSummary.autopilot_states.join("/"), true));
          }}
          if (typeof seiSummary.last_lat === "number" && typeof seiSummary.last_lon === "number") {{
            telemetryHud.appendChild(makeHudChip("GPS: " + seiSummary.last_lat.toFixed(5) + ", " + seiSummary.last_lon.toFixed(5), true));
          }}
          if (typeof seiSummary.peak_accel_mps2 === "number") {{
            telemetryHud.appendChild(makeHudChip("Peak Accel: " + seiSummary.peak_accel_mps2.toFixed(2) + " m/s²", true));
          }}
        }}
        telemetryHud.hidden = telemetryHud.childElementCount === 0;

        focusedCam = items[0].camera;
        soloMode = items.length === 1;

        items.forEach((entry, idx) => {{
          const tile = document.createElement("div");
          tile.className = "cam-tile" + (idx === 0 ? " focused" : "");

          const vid = document.createElement("video");
          vid.playsInline = true;
          vid.preload = "metadata";
          vid.muted = idx > 0;
          vid.controls = false;
          vid.src = buildMediaUrl(entry.job.id);
          vid.playbackRate = Number(speedSelect.value) || 1.0;

          tile.addEventListener("click", () => {{
            focusedCam = entry.camera;
            applySoloView();
          }});
          tile.addEventListener("dblclick", () => {{
            focusedCam = entry.camera;
            soloMode = !soloMode;
            applySoloView();
          }});

          const bar = document.createElement("div");
          bar.className = "cam-label-bar";
          const left = document.createElement("strong");
          left.textContent = entry.camera;
          const right = document.createElement("span");
          right.textContent = (entry.job.width && entry.job.height)
            ? (entry.job.width + "x" + entry.job.height)
            : "";
          bar.appendChild(left);
          bar.appendChild(right);

          tile.appendChild(vid);
          tile.appendChild(bar);
          multicamGrid.appendChild(tile);
          videoElements.push({{ camera: entry.camera, video: vid, tile: tile, job: entry.job }});

          if (idx === 0) {{
            masterVideo = vid;
            vid.addEventListener("loadedmetadata", () => {{
              const d = Number.isFinite(vid.duration) && vid.duration > 0 ? vid.duration : durationHint;
              masterScrubber.max = String((d || 30).toFixed(3));
              trimOutInput.value = String((d || 30).toFixed(2));
              updateTimeReadout();
            }});
            vid.addEventListener("timeupdate", () => {{
              updateTimeReadout();
              if (!vid.paused) {{
                syncAllVideos(vid.currentTime);
              }}
            }});
            vid.addEventListener("ended", () => {{
              playPauseBtn.textContent = "Play All";
            }});
          }}

          // Camera checkbox for multi-camera trim
          if (items.length > 1) {{
            const lbl = document.createElement("label");
            const cb = document.createElement("input");
            cb.type = "checkbox";
            cb.checked = true;
            cb.value = entry.camera;
            lbl.appendChild(cb);
            lbl.appendChild(document.createTextNode(entry.camera));
            trimCamChecks.appendChild(lbl);
          }}
        }});

        const dur = durationHint && durationHint > 0 ? durationHint : 30;
        masterScrubber.value = "0";
        masterScrubber.max = String(dur.toFixed(3));
        trimInInput.value = "0.00";
        trimOutInput.value = String(dur.toFixed(2));
        playPauseBtn.textContent = "Play All";
        transportBar.hidden = false;
        trimPanel.hidden = false;
        applySoloView();
        updateTimeReadout();
      }}

      function loadEventIntoStudio(ev) {{
        if (!ev) return;
        activeMode = {{ type: "event", event: ev }};
        const camsMap = ev.cameras || {{}};
        const ordered = [];
        USB_CAM_ORDER.forEach((c) => {{
          if (camsMap[c]) ordered.push({{ camera: c, job: camsMap[c] }});
        }});
        Object.keys(camsMap).forEach((k) => {{
          if (!USB_CAM_ORDER.includes(k)) ordered.push({{ camera: k, job: camsMap[k] }});
        }});
        mountStudioVideos(
          ordered,
          ev.duration_seconds || 30,
          ev.event_meta || {{}},
          ev.sei_summary || null,
          ev.event_fcpxml_url || null
        );
      }}

      function loadJobIntoStudio(job) {{
        if (!job) return;
        activeMode = {{ type: "job", job: job }};
        eventSelect.value = "";
        mountStudioVideos(
          [{{ camera: job.camera || "clip", job: job }}],
          job.duration_seconds || 15,
          {{}},
          job.sei_summary || null,
          job.fcpxml_path ? ("/fcpxml/" + encodeURIComponent(job.id)) : null
        );
        document.getElementById("multicam-studio-card").scrollIntoView({{ behavior: "smooth" }});
      }}

      eventSelect.addEventListener("change", () => {{
        const chosenId = eventSelect.value;
        const found = eventsCache.find((e) => e.event_id === chosenId);
        if (found) loadEventIntoStudio(found);
      }});

      playPauseBtn.addEventListener("click", async () => {{
        if (!masterVideo) return;
        if (masterVideo.paused) {{
          const t = masterVideo.currentTime;
          syncAllVideos(t);
          await Promise.all(videoElements.map((item) => item.video.play().catch(() => {{}})));
          playPauseBtn.textContent = "Pause All";
        }} else {{
          videoElements.forEach((item) => item.video.pause());
          playPauseBtn.textContent = "Play All";
        }}
      }});

      function stepBy(deltaSec) {{
        if (!masterVideo) return;
        videoElements.forEach((item) => item.video.pause());
        playPauseBtn.textContent = "Play All";
        const dur = Number.isFinite(masterVideo.duration) ? masterVideo.duration : Number(masterScrubber.max) || 30;
        const next = Math.max(0, Math.min(dur, (masterVideo.currentTime || 0) + deltaSec));
        masterVideo.currentTime = next;
        syncAllVideos(next);
        updateTimeReadout();
      }}

      stepBackGopBtn.addEventListener("click", () => stepBy(-0.75));
      stepFwdGopBtn.addEventListener("click", () => stepBy(0.75));

      soloToggleBtn.addEventListener("click", () => {{
        if (videoElements.length <= 1) return;
        soloMode = !soloMode;
        applySoloView();
      }});

      speedSelect.addEventListener("change", () => {{
        const rate = Number(speedSelect.value) || 1.0;
        videoElements.forEach((item) => {{ item.video.playbackRate = rate; }});
      }});

      masterScrubber.addEventListener("input", () => {{
        isScrubbing = true;
        const target = Number(masterScrubber.value) || 0;
        if (masterVideo) masterVideo.currentTime = target;
        syncAllVideos(target);
        timeReadout.textContent = target.toFixed(2) + "s / " + (Number(masterScrubber.max) || 0).toFixed(2) + "s";
      }});
      masterScrubber.addEventListener("change", () => {{ isScrubbing = false; }});

      function setTrimInFromCurrent() {{
        if (!masterVideo || trimPanel.hidden) return;
        trimInInput.value = (masterVideo.currentTime || 0).toFixed(2);
      }}
      function setTrimOutFromCurrent() {{
        if (!masterVideo || trimPanel.hidden) return;
        trimOutInput.value = Math.max(0.1, masterVideo.currentTime || 0).toFixed(2);
      }}

      setInBtn.addEventListener("click", setTrimInFromCurrent);
      setOutBtn.addEventListener("click", setTrimOutFromCurrent);

      document.addEventListener("keydown", (ev) => {{
        if (ev.defaultPrevented || ev.ctrlKey || ev.metaKey || ev.altKey) return;
        const t = ev.target;
        if (t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.isContentEditable)) {{
          return;
        }}
        if (ev.key === "i" || ev.key === "I") {{
          if (masterVideo && !trimPanel.hidden) {{
            ev.preventDefault();
            setTrimInFromCurrent();
          }}
        }} else if (ev.key === "o" || ev.key === "O") {{
          if (masterVideo && !trimPanel.hidden) {{
            ev.preventDefault();
            setTrimOutFromCurrent();
          }}
        }}
      }});

      trimExportBtn.addEventListener("click", async () => {{
        if (!activeMode) return;
        const startSec = Number(trimInInput.value);
        const endSec = Number(trimOutInput.value);
        if (!Number.isFinite(startSec) || !Number.isFinite(endSec) || endSec <= startSec || startSec < 0) {{
          setTrimStatus("Out point must be greater than In point (>= 0s).", "err");
          return;
        }}

        let url = "";
        const payload = {{ start_seconds: startSec, end_seconds: endSec }};
        const noteVal = (trimNoteInput.value || "").trim();
        if (noteVal) payload.note = noteVal;

        if (activeMode.type === "event") {{
          url = "/events/" + encodeURIComponent(activeMode.event.event_id) + "/trim";
          const allCbs = Array.from(trimCamChecks.querySelectorAll("input[type=checkbox]"));
          const checkedCams = allCbs.filter((cb) => cb.checked).map((cb) => cb.value);
          if (allCbs.length > 0 && checkedCams.length === 0) {{
            setTrimStatus("Select at least one camera angle to trim.", "err");
            return;
          }}
          if (checkedCams.length > 0) {{
            payload.cameras = checkedCams;
          }}
        }} else {{
          url = "/jobs/" + encodeURIComponent(activeMode.job.id) + "/trim";
        }}

        trimExportBtn.disabled = true;
        trimResultFcpxml.hidden = true;
        setTrimStatus("Losslessly slicing GOPs (+faststart, preserving 0x424242 SEI)...", "");

        try {{
          const resp = await fetch(url, {{
            method: "POST",
            headers: buildAuthHeaders(),
            body: JSON.stringify(payload),
          }});
          const data = await resp.json().catch(() => ({{}}));
          if (!resp.ok) {{
            setTrimStatus("Trim failed (" + resp.status + "): " + (data.error || "Unknown error"), "err");
          }} else {{
            const rangeTxt = "[" + Number(data.actual_start_seconds || startSec).toFixed(2) + "s .. " +
                             Number(data.actual_end_seconds || endSec).toFixed(2) + "s]";
            const exportedMsg = "Exported lossless trim " + rangeTxt + " -> " + (data.event_id || (data.job && data.job.filename) || "ok");
            const fcpxmlHref = data.event_fcpxml_url || data.fcpxml_url;
            await Promise.all([refreshEvents(false, data.event_id || null), refreshJobs(), refreshHealth()]);
            setTrimStatus(exportedMsg, "ok");
            if (fcpxmlHref) {{
              trimResultFcpxml.href = withTokenQuery(fcpxmlHref);
              trimResultFcpxml.hidden = false;
            }}
          }}
        }} catch (err) {{
          setTrimStatus("Trim error: " + String(err), "err");
        }} finally {{
          trimExportBtn.disabled = false;
        }}
      }});

      scanInboxBtn.addEventListener("click", async () => {{
        scanInboxBtn.disabled = true;
        setStatus("Scanning Pixel 11 Pro inbox directory...", "");
        try {{
          const resp = await fetch("/ingest/scan", {{
            method: "POST",
            headers: buildAuthHeaders(),
            body: JSON.stringify({{}}),
          }});
          const data = await resp.json().catch(() => ({{}}));
          if (!resp.ok) {{
            setStatus("Inbox scan failed (" + resp.status + "): " + (data.error || "Unknown error"), "err");
          }} else {{
            setStatus(
              "Inbox scan complete: ingested=" + (data.ingested || 0) +
              ", deduplicated=" + (data.deduplicated || 0) +
              ", deferred=" + (data.deferred_unready || 0),
              (data.errors && data.errors.length) ? "err" : "ok"
            );
          }}
        }} catch (err) {{
          setStatus("Inbox scan error: " + String(err), "err");
        }} finally {{
          scanInboxBtn.disabled = false;
          await Promise.all([refreshEvents(false), refreshJobs(), refreshHealth()]);
        }}
      }});

      refreshEventsBtn.addEventListener("click", () => refreshEvents(false));

      async function refreshEvents(preserveSelection, selectEventId) {{
        try {{
          const resp = await fetch("/events?limit=50", {{ cache: "no-store" }});
          if (!resp.ok) return;
          const data = await resp.json();
          eventsCache = Array.isArray(data.events) ? data.events : [];
          const prevVal = selectEventId || (preserveSelection ? eventSelect.value : eventSelect.value);
          clearChildren(eventSelect);

          if (eventsCache.length === 0) {{
            const opt = document.createElement("option");
            opt.value = "";
            opt.textContent = "No synced 6-camera events yet (drop clips in inbox or PUT /ingest)";
            eventSelect.appendChild(opt);
            return;
          }}

          eventsCache.forEach((ev) => {{
            const opt = document.createElement("option");
            opt.value = ev.event_id;
            const loc = ev.event_meta && (ev.event_meta.city || ev.event_meta.street)
              ? " — " + [ev.event_meta.street, ev.event_meta.city].filter(Boolean).join(", ")
              : "";
            const seiTag = ev.has_sei ? " [SEI]" : "";
            opt.textContent = ev.event_id + " (" + ev.camera_count + " cams, " +
                              Number(ev.duration_seconds || 0).toFixed(1) + "s)" + seiTag + loc;
            eventSelect.appendChild(opt);
          }});

          const targetEv = eventsCache.find((e) => e.event_id === prevVal) || eventsCache[0];
          if (targetEv) {{
            eventSelect.value = targetEv.event_id;
            if (!activeMode || selectEventId || (activeMode.type === "event" && (!preserveSelection || activeMode.event.event_id === targetEv.event_id))) {{
              loadEventIntoStudio(targetEv);
            }}
          }}
        }} catch (_err) {{}}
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
          empty.textContent = "No captures yet. Tap Capture Live-Cam Now above or sync an event from Pixel 11 Pro.";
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
          if (job.event_id) {{
            badges.appendChild(makeBadge("event:" + String(job.event_id)));
          }}
          if (job.has_sei) {{
            badges.appendChild(makeBadge("0x424242 SEI", "uploaded"));
          }}
          if (typeof job.duration_seconds === "number") {{
            badges.appendChild(makeBadge(job.duration_seconds.toFixed(1) + "s"));
          }}
          const trimBtn = document.createElement("button");
          trimBtn.type = "button";
          trimBtn.className = "sec-btn";
          trimBtn.style.padding = "2px 8px";
          trimBtn.style.fontSize = "0.75rem";
          trimBtn.textContent = "Open in Trimmer";
          trimBtn.addEventListener("click", () => loadJobIntoStudio(job));
          badges.appendChild(trimBtn);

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
          await Promise.all([refreshHealth(), refreshJobs(), refreshEvents(true)]);
        }}
      }});

      Promise.all([refreshHealth(), refreshReadiness(), refreshEvents(false), refreshJobs()]);
    }})();
  </script>
</body>
</html>
"""


class _PayloadTooLargeError(Exception):
    """Raised when an HTTP request body exceeds MAX_POST_BODY_BYTES or MAX_INGEST_BYTES."""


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
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                logger.debug("Client disconnected while sending HTTP response")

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

    def _stream_chunked_to_sink(self, sink: Any, max_bytes: int) -> int:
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

            if total_bytes + chunk_size > max_bytes:
                raise _PayloadTooLargeError("Request body too large")

            remaining = chunk_size
            while remaining > 0:
                part = self.rfile.read(min(INGEST_STREAM_CHUNK_BYTES, remaining))
                if not part:
                    raise _BadRequestError(
                        "Unexpected EOF reading chunked data",
                        close_connection=True,
                    )
                sink.write(part)
                remaining -= len(part)
                total_bytes += len(part)

            crlf = self.rfile.readline(4)
            if crlf not in (b"\r\n", b"\n"):
                raise _BadRequestError(
                    "Malformed chunk terminator in Transfer-Encoding: chunked body",
                    close_connection=True,
                )

        return total_bytes

    def _read_chunked_body(self) -> bytes:
        chunks: list[bytes] = []

        class _MemSink:
            def write(self, data: bytes) -> int:
                chunks.append(data)
                return len(data)

        self._stream_chunked_to_sink(_MemSink(), MAX_POST_BODY_BYTES)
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

        if path == "/events":
            query = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)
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
                if limit < 1 or limit > 200:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "limit must be between 1 and 200"},
                        head_only=head_only,
                    )
                    return
            events = list_events_payload(self.server.pipeline, limit=limit)
            self._send_json(HTTPStatus.OK, {"events": events}, head_only=head_only)
            return

        if path.startswith("/events/"):
            rest = path[len("/events/"):].strip("/")
            parts = [urllib.parse.unquote(p) for p in rest.split("/") if p]
            if len(parts) == 1:
                try:
                    ev_payload = get_event_payload(self.server.pipeline, parts[0])
                except ConfigError as exc:
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)}, head_only=head_only)
                    return
                if ev_payload is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": "Event not found"}, head_only=head_only)
                    return
                self._send_json(HTTPStatus.OK, {"event": ev_payload}, head_only=head_only)
                return
            if len(parts) == 2 and parts[1] == "fcpxml":
                if not self._check_media_auth(parsed.query, head_only=head_only):
                    return
                self._handle_event_fcpxml(parts[0], head_only=head_only)
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"}, head_only=head_only)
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

        if path.startswith("/fcpxml/"):
            if not self._check_media_auth(parsed.query, head_only=head_only):
                return
            raw_job_id = path[len("/fcpxml/"):]
            job_id = urllib.parse.unquote(raw_job_id).strip("/")
            if not job_id or "/" in job_id:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"}, head_only=head_only)
                return
            self._handle_job_fcpxml(job_id, head_only=head_only)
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

    def _is_in_allowed_roots(self, target_path: Path) -> bool:
        recordings_root = Path(self.server.config.general.recordings_dir).expanduser().resolve()
        state_root = Path(self.server.config.general.state_dir).expanduser().resolve()
        return target_path.is_relative_to(recordings_root) or target_path.is_relative_to(state_root)

    def _handle_event_fcpxml(self, raw_event_id: str, *, head_only: bool) -> None:
        try:
            event_id = validate_event_id(raw_event_id)
        except ConfigError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)}, head_only=head_only)
            return

        jobs = self.server.pipeline.queue.list_event_jobs(event_id)
        if not jobs:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Event not found"}, head_only=head_only)
            return

        rec_root = Path(self.server.config.general.recordings_dir).expanduser().resolve()
        fcpxml_path = (rec_root / event_id / f"{event_id}.fcpxml").resolve()
        if not fcpxml_path.is_file():
            refreshed = refresh_event_multicam_fcpxml(self.server.pipeline, event_id)
            if refreshed is not None:
                fcpxml_path = refreshed.resolve()
        if not self._is_in_allowed_roots(fcpxml_path) or not fcpxml_path.is_file():
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "FCPXML not found"}, head_only=head_only)
            return

        content = fcpxml_path.read_bytes()
        self._send_bytes(
            HTTPStatus.OK,
            "application/xml; charset=utf-8",
            content,
            extra_headers={
                "Content-Disposition": f'attachment; filename="{event_id}.fcpxml"',
                "X-Content-Type-Options": "nosniff",
            },
            head_only=head_only,
        )

    def _handle_job_fcpxml(self, job_id: str, *, head_only: bool) -> None:
        job = self.server.pipeline.queue.get_job(job_id)
        if job is None or not job.fcpxml_path:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "FCPXML not found"}, head_only=head_only)
            return
        try:
            fcpxml_path = Path(job.fcpxml_path).resolve()
        except OSError:
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"}, head_only=head_only)
            return
        if fcpxml_path.suffix.lower() != ".fcpxml" or not self._is_in_allowed_roots(fcpxml_path):
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"}, head_only=head_only)
            return
        if not fcpxml_path.is_file():
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "FCPXML not found"}, head_only=head_only)
            return
        content = fcpxml_path.read_bytes()
        self._send_bytes(
            HTTPStatus.OK,
            "application/xml; charset=utf-8",
            content,
            extra_headers={
                "Content-Disposition": f'attachment; filename="{fcpxml_path.name}"',
                "X-Content-Type-Options": "nosniff",
            },
            head_only=head_only,
        )

    def _handle_media(self, job_id: str, *, head_only: bool) -> None:
        job = self.server.pipeline.queue.get_job(job_id)
        if job is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Job not found"}, head_only=head_only)
            return

        if not job.local_path or not str(job.local_path).strip():
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"}, head_only=head_only)
            return

        try:
            media_path = Path(job.local_path).resolve()
        except OSError:
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden"}, head_only=head_only)
            return

        if media_path.suffix.lower() != ".mp4" or not self._is_in_allowed_roots(media_path):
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

    def do_PUT(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        if not path.startswith("/ingest/"):
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Not found"}, close_connection=True)
            return

        if not self._check_auth():
            return

        rest = path[len("/ingest/"):].strip("/")
        segments = [urllib.parse.unquote(s) for s in rest.split("/") if s]
        if len(segments) != 2:
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": "Expected PUT /ingest/<event_id>/<filename>"},
                close_connection=True,
            )
            return

        raw_event_id, raw_filename = segments[0], segments[1]
        query = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)
        expected_sha256 = self.headers.get("X-SHA256") or (
            query["sha256"][0] if "sha256" in query and query["sha256"] else None
        )
        camera_hint = query["camera"][0] if "camera" in query and query["camera"] else None
        note = query["note"][0] if "note" in query and query["note"] else None
        no_upload = (
            query["no_upload"][0].lower() in ("1", "true", "yes")
            if "no_upload" in query and query["no_upload"]
            else False
        )

        transfer_encoding = self.headers.get("Transfer-Encoding")
        is_chunked = False
        content_length = 0
        if transfer_encoding is not None and transfer_encoding.strip():
            if transfer_encoding.strip().lower() != "chunked":
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": f"Unsupported Transfer-Encoding: {transfer_encoding.strip()!r}"},
                    close_connection=True,
                )
                return
            is_chunked = True
        else:
            raw_len = self.headers.get("Content-Length")
            if raw_len is None or raw_len.strip() == "":
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "Missing Content-Length or Transfer-Encoding: chunked on PUT /ingest"},
                    close_connection=True,
                )
                return
            try:
                content_length = int(raw_len.strip())
            except ValueError:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "Invalid Content-Length header"},
                    close_connection=True,
                )
                return
            if content_length <= 0:
                self._send_json(
                    HTTPStatus.BAD_REQUEST,
                    {"error": "PUT /ingest body must not be empty"},
                    close_connection=True,
                )
                return
            if content_length > MAX_INGEST_BYTES:
                self._send_json(
                    HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                    {"error": f"PUT /ingest exceeds {MAX_INGEST_BYTES} byte limit"},
                    close_connection=True,
                )
                return

        body_consumed = False

        def _body_reader(sink: Any) -> int:
            nonlocal body_consumed
            if is_chunked:
                total = self._stream_chunked_to_sink(sink, MAX_INGEST_BYTES)
                body_consumed = True
                return total

            remaining = content_length
            total = 0
            while remaining > 0:
                chunk = self.rfile.read(min(INGEST_STREAM_CHUNK_BYTES, remaining))
                if not chunk:
                    raise _BadRequestError(
                        "Incomplete PUT /ingest request body",
                        close_connection=True,
                    )
                sink.write(chunk)
                remaining -= len(chunk)
                total += len(chunk)
            body_consumed = True
            return total

        try:
            outcome = ingest_event_stream(
                pipeline=self.server.pipeline,
                event_id=raw_event_id,
                filename=raw_filename,
                stream_writer=_body_reader,
                expected_sha256=expected_sha256,
                source_detail=f"http:put:{self.client_address[0]}",
                camera_hint=camera_hint,
                note=note,
                no_upload=no_upload,
            )
        except (IngestTooLargeError, _PayloadTooLargeError) as exc:
            self._send_json(
                HTTPStatus.REQUEST_ENTITY_TOO_LARGE,
                {"error": str(exc)},
                close_connection=True,
            )
            return
        except (_BadRequestError, ConfigError, IngestError, MediaValidationError) as exc:
            close_conn = not body_consumed or (
                isinstance(exc, _BadRequestError) and exc.close_connection
            )
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                {"error": str(exc)},
                close_connection=close_conn,
            )
            return
        except Exception as exc:
            logger.exception("Unexpected error during PUT /ingest/%s/%s", raw_event_id, raw_filename)
            self._send_json(
                HTTPStatus.INTERNAL_SERVER_ERROR,
                {"error": str(exc)},
                close_connection=not body_consumed,
            )
            return

        if outcome.deduplicated:
            status_code = HTTPStatus.OK
        elif outcome.kind == "metadata" or no_upload or (outcome.job and outcome.job.status == "uploaded"):
            status_code = HTTPStatus.CREATED
        else:
            status_code = HTTPStatus.ACCEPTED

        self._send_json(status_code, outcome.to_dict())

    def do_POST(self) -> None:
        parsed = urllib.parse.urlsplit(self.path)
        path = parsed.path

        is_trigger = path == "/trigger"
        is_retry = path == "/retry"
        is_ingest_scan = path == "/ingest/scan"
        event_trim_id: str | None = None
        job_trim_id: str | None = None

        if path.startswith("/events/") and path.endswith("/trim"):
            mid = path[len("/events/") : -len("/trim")].strip("/")
            if mid and "/" not in mid:
                event_trim_id = urllib.parse.unquote(mid)
        elif path.startswith("/jobs/") and path.endswith("/trim"):
            mid = path[len("/jobs/") : -len("/trim")].strip("/")
            if mid and "/" not in mid:
                job_trim_id = urllib.parse.unquote(mid)

        if not (is_trigger or is_retry or is_ingest_scan or event_trim_id or job_trim_id):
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
            if is_trigger:
                payload["capture_ok"] = False
                payload["upload_ok"] = False
            self._send_json(
                HTTPStatus.BAD_REQUEST,
                payload,
                close_connection=exc.close_connection,
            )
            return

        if is_trigger:
            self._handle_trigger(body)
        elif is_retry:
            self._handle_retry(body)
        elif is_ingest_scan:
            self._handle_ingest_scan(body)
        elif event_trim_id is not None:
            self._handle_event_trim(event_trim_id, body)
        elif job_trim_id is not None:
            self._handle_job_trim(job_trim_id, body)

    def _extract_trim_params(
        self, body: dict[str, Any]
    ) -> tuple[float, float, str | None, bool]:
        raw_start = body.get("start_seconds", body.get("in_seconds"))
        raw_end = body.get("end_seconds", body.get("out_seconds"))
        if raw_start is None or raw_end is None:
            raise ConfigError("Both 'start_seconds' and 'end_seconds' are required")
        if isinstance(raw_start, bool) or not isinstance(raw_start, (int, float)):
            raise ConfigError("'start_seconds' must be a number")
        if isinstance(raw_end, bool) or not isinstance(raw_end, (int, float)):
            raise ConfigError("'end_seconds' must be a number")

        note: str | None = None
        if "note" in body and body["note"] is not None:
            if not isinstance(body["note"], str):
                raise ConfigError("'note' must be a string")
            note = body["note"]

        no_upload = False
        if "no_upload" in body and body["no_upload"] is not None:
            if not isinstance(body["no_upload"], bool):
                raise ConfigError("'no_upload' must be a boolean")
            no_upload = body["no_upload"]

        return float(raw_start), float(raw_end), note, no_upload

    def _handle_ingest_scan(self, body: dict[str, Any]) -> None:
        keep_inbox: bool | None = None
        if "keep_inbox" in body and body["keep_inbox"] is not None:
            if not isinstance(body["keep_inbox"], bool):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "'keep_inbox' must be a boolean"})
                return
            keep_inbox = body["keep_inbox"]

        no_upload = False
        if "no_upload" in body and body["no_upload"] is not None:
            if not isinstance(body["no_upload"], bool):
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "'no_upload' must be a boolean"})
                return
            no_upload = body["no_upload"]

        summary = scan_inbox(self.server.pipeline, keep_inbox=keep_inbox, no_upload=no_upload)
        self._send_json(HTTPStatus.OK, summary.to_dict())

    def _handle_event_trim(self, event_id: str, body: dict[str, Any]) -> None:
        try:
            start_sec, end_sec, note, no_upload = self._extract_trim_params(body)
            cameras: list[str] | None = None
            if "cameras" in body and body["cameras"] is not None:
                raw_cams = body["cameras"]
                if not isinstance(raw_cams, list) or not all(isinstance(c, str) for c in raw_cams):
                    raise ConfigError("'cameras' must be a list of camera angle strings")
                cameras = raw_cams

            result = trim_event_bundle(
                self.server.pipeline,
                event_id=event_id,
                start_seconds=start_sec,
                end_seconds=end_sec,
                cameras=cameras,
                note=note,
                no_upload=no_upload,
            )
        except QueueError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
            return
        except ConfigError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return
        except (CaptureError, MediaValidationError, Exception) as exc:
            logger.exception("Event trim failed for %s", event_id)
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        all_uploaded = no_upload or all(j.get("status") == "uploaded" for j in result.get("jobs", []))
        status_code = HTTPStatus.CREATED if all_uploaded else HTTPStatus.ACCEPTED
        self._send_json(status_code, result)

    def _handle_job_trim(self, job_id: str, body: dict[str, Any]) -> None:
        try:
            start_sec, end_sec, note, no_upload = self._extract_trim_params(body)
            result = trim_single_job(
                self.server.pipeline,
                job_id=job_id,
                start_seconds=start_sec,
                end_seconds=end_sec,
                note=note,
                no_upload=no_upload,
            )
        except QueueError as exc:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": str(exc)})
            return
        except ConfigError as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
            return
        except (CaptureError, MediaValidationError, Exception) as exc:
            logger.exception("Job trim failed for %s", job_id)
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})
            return

        uploaded_ok = no_upload or result["job"].get("status") == "uploaded"
        status_code = HTTPStatus.CREATED if uploaded_ok else HTTPStatus.ACCEPTED
        self._send_json(status_code, result)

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
    """Threaded HTTP trigger, ingest, and 6-Camera Studio server."""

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

    def _run_inbox_scan_safe(self) -> None:
        try:
            scan_inbox(self.pipeline)
        except Exception:
            logger.exception("Periodic inbox scan failed")

    def _retry_loop(self) -> None:
        interval = float(self.config.server.retry_interval_seconds)
        self._run_inbox_scan_safe()
        self._run_prereq_check_safe()
        while not self._stop_event.wait(interval):
            self._run_inbox_scan_safe()
            try:
                self.pipeline.retry_pending()
            except Exception:
                logger.exception("Periodic background retry failed")
            self._run_prereq_check_safe()

    def _join_retry_thread(self) -> None:
        if self._retry_thread is not None and self._retry_thread.is_alive():
            self._retry_thread.join(timeout=5.0)

    def handle_error(self, request: Any, client_address: Any) -> None:
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError, TimeoutError)):
            logger.debug("HTTP client %s disconnected cleanly: %s", client_address, exc)
            return
        super().handle_error(request, client_address)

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
