# tesla-livecam

**In-the-moment Tesla Live-Cam capture and automatic NLE-ready upload for a 2026 Model Y.**

`tesla-livecam` is a zero-dependency (Python `>=3.11` stdlib + `ffmpeg`/`ffprobe`) personal production tool that turns capturing your 2026 Model Y's Live-Cam into a single action:

1. **Trigger in one action** via CLI (`tesla-livecam capture`), a GNOME hotkey / desktop launcher (`contrib/tesla-livecam.desktop`), or a phone shortcut hitting the local HTTP server (`POST /trigger`).
2. **Validate & normalize immediately** into a fast-start H.264 `.mp4` (`-movflags +faststart`) + companion `.json` metadata sidecar (SHA-256, resolution, fps, frame count, vehicle, upload state).
3. **Auto-upload durably** to your NLE editing directory (`local_dir`), Google Drive (`gdrive`), HTTP/WebDAV/presigned endpoint (`http`), or `rclone`/`scp` (`command`), backed by a persistent SQLite WAL queue with exponential backoff and crash recovery. Local recordings are never deleted on failed or interrupted uploads.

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

# 3. Trigger an immediate capture + auto-upload
tesla-livecam capture --duration 5 --note "quickstart test"

# 4. Inspect queue & job metadata
tesla-livecam status

# 5. Retry any pending uploads (or start the HTTP trigger daemon)
tesla-livecam retry
tesla-livecam serve
```

> **Note**: When running from a source checkout without installing into your `PATH`, replace `tesla-livecam` with `PYTHONPATH=src python3 -m tesla_livecam.cli`.

---

## Why 2026 Model Y Live-Cam Uses Pluggable Capture

Tesla's Sentry Mode Live Camera (including the **2026 Model Y**) streams end-to-end encrypted video over Tesla's **Hermes / WebRTC** protocol exclusively to the authenticated Tesla mobile app. Tesla's Fleet API does not expose a public live-video stream endpoint.

To deliver a reliable one-action workflow without fragile reverse-engineered Tesla login cookies, `tesla-livecam` separates **triggering, validation, queueing, and uploading** from **how the live view enters your machine**:

| Adapter | How It Captures | Best For |
| :--- | :--- | :--- |
| `adb` | Android `screenrecord` over USB or Wireless ADB (`1..180`s) | Everyday capture from an Android phone running the Tesla app |
| `stream` | `ffmpeg` capture from RTSP / HTTP / HLS / V4L2 / `go2rtc` / HDMI capture | Always-on home screen-mirror or WebRTC/HDMI bridge |
| `command` | Any custom shell-free `argv` command writing `{output_path}` | Custom Linux desktop (`wf-recorder`), scrcpy, or hardware scripts |
| `fixture` | `ffmpeg` `testsrc2` synthetic video or local `.mp4` sample | Testing, CI, and verifying upload backends without vehicle hardware |

See [`docs/SETUP.md`](docs/SETUP.md) for complete step-by-step instructions covering:
- **2026 Model Y** vehicle & Tesla account prerequisites (Sentry Mode, View Live Camera via Mobile App, Premium Connectivity)
- **Android ADB** setup (USB & Wireless Debugging, 180s limit, cropping/rotation `video_filter`)
- **Storage backends** (`local_dir`, `gdrive`, `http`, `command` / `rclone`)
- **One-action daily triggers** (GNOME shortcut, `systemd --user` units, iOS/Android HTTP shortcut)

---

## CLI Reference & Exit Codes

Global options (accepted before or after the subcommand):
- `--config <path>`: Use an explicit TOML config file (overrides `TESLA_LIVECAM_CONFIG` and `~/.config/tesla-livecam/config.toml`).
- `--json`: Emit machine-readable JSON to `stdout`.

Subcommands:
- `tesla-livecam init [--force]` — Write default `config.toml` and create `recordings_dir` / `state_dir`.
- `tesla-livecam capture [--adapter <name>] [--duration <sec>] [--note <text>] [--no-upload]` — Capture, validate, queue, and upload.
- `tesla-livecam status [--status <filter>] [--limit <n>]` — Show queue counts and recent jobs.
- `tesla-livecam retry [--include-failed] [--id <job_id>]` — Recover interrupted uploads and retry due jobs.
- `tesla-livecam serve [--host <ip>] [--port <port>]` — Run the local HTTP trigger server and background retry loop.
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

## HTTP Trigger Server API (`tesla-livecam serve`)

When `server.auth_token` is set, `POST /trigger` and `POST /retry` require `Authorization: Bearer <token>` or `X-Tesla-Livecam-Token: <token>`. POST bodies are capped at 64 KiB (`413` if larger); an empty body defaults to `{}`.

- `GET /health` -> `200` server status, active adapter/backend, and queue counts.
- `GET /jobs?status=<status>&limit=<1..500>` -> `200` list of queued/completed jobs.
- `GET /jobs/<id>` -> `200` single job record or `404`.
- `POST /trigger` -> optional JSON `{"duration": 15, "adapter": "adb", "note": "...", "async": false}`:
  - `201` when captured and uploaded (`capture_ok: true, upload_ok: true`)
  - `202` when captured locally and upload queued (`capture_ok: true, upload_ok: false`), or when `async: true`
  - `400` on invalid payload/config; `500` if capture failed
- `POST /retry` -> optional JSON `{"include_failed": false, "job_id": "..."}` -> `200` `RetrySummary` (or `404` if `job_id` missing).

---

## Data Safety & Recovery Guarantees

- **Zero corrupt uploads**: Captures write to a `.raw.part.mp4` temp file, normalize with `-movflags +faststart`, and pass `ffprobe` validation (video stream, `size > 0`, `duration > 0`, `nb_frames > 0`) before entering `queue.db`.
- **Never lose footage**: Failed or interrupted uploads never delete your local `.mp4` or `.json` sidecar (`general.delete_local_after_upload = false` by default).
- **Atomic local writes**: `local_dir` copies via `.part.<pid>.tmp` + `fsync()` + size & SHA-256 verification + `os.replace()`.
- **Cross-process safety**: `<state_dir>/capture.lock` and `<state_dir>/upload.lock` (`fcntl.flock`) prevent collisions across CLI triggers, HTTP requests, and `systemd` retry timers.

---

## License

Licensed under the **GNU General Public License v3.0 or later** (`GPL-3.0-or-later`). See [`LICENSE`](LICENSE).
