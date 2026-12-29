# tesla-livecam

**In-the-moment Tesla Live-Cam capture and automatic NLE-ready upload for a 2026 Model Y.**

`tesla-livecam` (`v0.2.0`) is a zero-dependency (Python `>=3.11` stdlib + `ffmpeg`/`ffprobe`) personal production tool that turns capturing your 2026 Model Y's Live-Cam into a single action:

1. **Trigger in one action** via the **One-Tap Web Control Deck** (`GET /` on `tesla-livecam serve` with mobile Add-to-Home-Screen manifest, duration presets, camera tag, and inline Range-streamed `<video>` preview), CLI (`tesla-livecam capture`), a GNOME hotkey / desktop launcher (`contrib/tesla-livecam.desktop`), or a phone shortcut hitting `POST /trigger`.
2. **Validate & package immediately for NLE editing** into a fast-start H.264/AAC `.mp4` (`-movflags +faststart`, `keep_audio = true` by default, embedded MP4 `title`/`artist`/`creation_time`/`comment` tags) + companion `.json` metadata sidecar + **FCPXML v1.10** (`.fcpxml`) clip/marker/keyword sidecar for DaVinci Resolve, Final Cut Pro, and Premiere Pro.
3. **Auto-upload durably** to your NLE editing directory (`local_dir`), Google Drive (`gdrive`), HTTP/WebDAV/presigned endpoint (`http`), or `rclone`/`scp` (`command`), backed by a persistent SQLite WAL queue with exponential backoff, crash recovery, and once-daily manual setup prerequisite reminders (`notify-send` + optional Discord/Slack `general.webhook_url`). Local recordings are never deleted on failed or interrupted uploads.

---

## Quickstart (Out-of-the-Box Dry Run)

`tesla-livecam` ships with a built-in `fixture` capture adapter (powered by `ffmpeg` `testsrc2`) and `local_dir` storage backend so you can test the full pipeline before connecting your vehicle or phone.

```bash
# Install editable or run directly from source with PYTHONPATH=src
uv sync
# or: PYTHONPATH=src python3 -m tesla_livecam.cli --help

# 1. Create ~/.config/tesla-livecam/config.toml and working directories
tesla-livecam init

# 2. Verify ffmpeg, ffprobe, directories, queue.db, capture, and storage
tesla-livecam doctor

# 3. Trigger an immediate capture + auto-upload (with optional camera angle & note)
tesla-livecam capture --duration 5 --camera front --note "quickstart test"

# 4. Inspect queue & job metadata
tesla-livecam status

# 5. Start the One-Tap Web Control Deck & HTTP trigger daemon (http://127.0.0.1:8787/)
tesla-livecam serve
```

> **Note**: When running from a source checkout without installing into your `PATH`, replace `tesla-livecam` with `PYTHONPATH=src python3 -m tesla_livecam.cli`.

---

## Why 2026 Model Y Live-Cam Uses Pluggable Capture

Tesla's Sentry Mode Live Camera (including the **2026 Model Y**) streams end-to-end encrypted video over Tesla's **Hermes / WebRTC** protocol exclusively to the authenticated Tesla mobile app. Tesla's Fleet API does not expose a public live-video stream endpoint.

To deliver a reliable one-action workflow without fragile reverse-engineered Tesla login cookies, `tesla-livecam` separates **triggering, validation, queueing, and uploading** from **how the live view enters your machine**:

| Adapter | How It Captures | Best For |
| :--- | :--- | :--- |
| `adb` | Android `screenrecord` over USB or Wireless ADB (`1..180`s; default `method = "pull"` for accurate VFR timestamps, plus optional `launch_tesla_app = true`) | Everyday capture from an Android phone running the Tesla app |
| `stream` | `ffmpeg` capture from RTSP / HTTP / HLS / V4L2 / `go2rtc` / HDMI capture (preserving audio when `keep_audio = true`) | Always-on home screen-mirror or WebRTC/HDMI bridge |
| `command` | Any custom shell-free `argv` command writing `{output_path}` | Custom Linux desktop (`wf-recorder`), scrcpy, or hardware scripts |
| `fixture` | `ffmpeg` `testsrc2` synthetic video or local `.mp4` sample | Testing, CI, and verifying upload backends without vehicle hardware |

See [`docs/SETUP.md`](docs/SETUP.md) for complete step-by-step instructions covering:
- **2026 Model Y** vehicle & Tesla account prerequisites (Sentry Mode, View Live Camera via Mobile App, Premium Connectivity)
- **Android ADB** setup (`method = "pull"` VFR accuracy vs `"exec-out"`, `launch_tesla_app`, USB & Wireless Debugging, 180s limit)
- **NLE Editing Package** (`keep_audio`, MP4 metadata tags, `--camera`, `.fcpxml` FCPXML v1.10 import)
- **Storage backends** (`local_dir`, `gdrive`, `http`, `command` / `rclone`)
- **One-Tap Web Control Deck**, once-daily prerequisite reminders (`general.webhook_url`), and `systemd --user` triggers

---

## CLI Reference & Exit Codes

Global options (accepted before or after the subcommand):
- `--config <path>`: Use an explicit TOML config file (overrides `TESLA_LIVECAM_CONFIG` and `~/.config/tesla-livecam/config.toml`).
- `--json`: Emit machine-readable JSON to `stdout`.

Subcommands:
- `tesla-livecam init [--force]` — Write default `config.toml` and create `recordings_dir` / `state_dir`.
- `tesla-livecam capture [--adapter <name>] [--duration <sec>] [--camera <angle>] [--note <text>] [--no-upload]` — Capture, validate, package (`.mp4`, `.json`, `.fcpxml`), queue, and upload. Camera presets: `all`, `front`, `rear`, `left_pillar`, `right_pillar`, `cabin` (or any safe slug matching `^[A-Za-z0-9_-]{1,64}$`).
- `tesla-livecam status [--status <filter>] [--limit <n>]` — Show queue counts and recent jobs.
- `tesla-livecam retry [--include-failed] [--id <job_id>]` — Recover interrupted uploads, retry due jobs, and evaluate once-daily prerequisite reminders.
- `tesla-livecam serve [--host <ip>] [--port <port>]` — Run the One-Tap Web Control Deck, HTTP trigger server, media Range streamer, and background retry/reminder loop.
- `tesla-livecam doctor` — Validate environment, toolchain, capture adapter, and storage backend.

### Exit Codes

| Code | Meaning |
| :---: | :--- |
| `0` | Success (capture + upload succeeded, `--no-upload`, `retry` with nothing remaining, or `doctor` passed) |
| `1` | General runtime error, `QueueError` (e.g., unknown `--id`), or `doctor` required check failed |
| `2` | Invalid CLI arguments or `ConfigError` |
| `3` | Capture or media validation failed (`AdapterUnavailableError`, `CaptureError`, `MediaValidationError`) |
| `4` | Capture saved locally, but upload failed / queued for retry (`pending_retry` or `failed`) |

---

## One-Tap Web Control Deck & HTTP API (`tesla-livecam serve`)

When `server.auth_token` is set:
- `POST /trigger` and `POST /retry` require `Authorization: Bearer <token>` or `X-Tesla-Livecam-Token: <token>`.
- `GET` / `HEAD /media/<job_id>` accepts `Authorization: Bearer <token>`, `X-Tesla-Livecam-Token: <token>`, or `?token=<token>` (persisted in browser `sessionStorage` by the Web Control Deck).
- POST bodies are capped at 64 KiB (`413` if larger); an empty body defaults to `{}`.

Routes:
- `GET /` -> Zero-dependency mobile-responsive **One-Tap Live-Cam Studio** Web UI (duration presets `15s`/`30s`/`60s`/`180s`, camera selector, scene note, `sessionStorage` bearer token, readiness banner, queue status + Retry button, and inline `<video>` preview).
- `GET /manifest.webmanifest` -> Web App Manifest (`application/manifest+json`) for mobile Add-to-Home-Screen.
- `GET /readiness` -> `200` JSON `{"ready": bool, "issues": [...], "adapter": ..., "backend": ...}` evaluating manual setup prerequisites.
- `GET /health` -> `200` server status, active adapter/backend, queue counts, and `auth_required`.
- `GET /jobs?status=<status>&limit=<1..500>` -> `200` list of queued/completed jobs.
- `GET /jobs/<id>` -> `200` single job record or `404`.
- `GET` / `HEAD /media/<job_id>` -> Streams tracked `.mp4` recordings with HTTP `200` / `206 Partial Content` `Range: bytes=...` seeking support (`416` on invalid/unsatisfiable ranges, strict path guard inside `recordings_dir`/`state_dir`).
- `POST /trigger` -> optional JSON `{"duration": 15, "adapter": "adb", "camera": "front", "note": "...", "async": false}`:
  - `201` when captured and uploaded (`capture_ok: true, upload_ok: true`)
  - `202` when captured locally and upload queued (`capture_ok: true, upload_ok: false`), or when `async: true`
  - `400` on invalid payload/config; `500` if capture failed
- `POST /retry` -> optional JSON `{"include_failed": false, "job_id": "..."}` -> `200` `RetrySummary` (or `404` if `job_id` missing).

---

## Automated Prerequisite Reminders & Cleared Confirmation

While `capture.adapter == "fixture"` or a required `adb`/`gdrive`/`ffmpeg` prerequisite is incomplete, `tesla-livecam serve` and `tesla-livecam retry` track reminder state durably in `<state_dir>/prereq_reminders.json` (guarded by `reminders.lock`):
- Emits at most **one reminder per 24 hours** via `notify-send` (`general.notify = true`) and/or Discord/Slack webhook (`general.webhook_url` / `TESLA_LIVECAM_WEBHOOK_URL`).
- Automatically suppresses reminders once all prerequisites are ready, and emits a **one-time cleared confirmation** (`"Tesla Live-Cam Ready"`) when transitioning from pending to ready.

---

## Data Safety & Recovery Guarantees

- **Zero corrupt uploads**: Captures write to a `.raw.part.mp4` temp file, normalize with `-movflags +faststart`, and pass `ffprobe` validation (video stream, `size > 0`, `duration > 0`, `nb_frames > 0`) before entering `queue.db`.
- **Never lose footage**: Failed or interrupted uploads never delete your local `.mp4`, `.json` sidecar, or `.fcpxml` timeline file (`general.delete_local_after_upload = false` by default).
- **Atomic local writes**: `local_dir` copies via `.part.<pid>.tmp` + `fsync()` + size & SHA-256 verification + `os.replace()`.
- **Cross-process safety**: `<state_dir>/capture.lock`, `<state_dir>/upload.lock`, and `<state_dir>/reminders.lock` (`fcntl.flock`) prevent collisions across CLI triggers, HTTP requests, and `systemd` retry timers.

---

## License

Licensed under the **GNU General Public License v3.0 or later** (`GPL-3.0-or-later`). See [`LICENSE`](LICENSE).
