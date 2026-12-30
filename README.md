# tesla-livecam

**Lossless 6-Camera ~30s USB Extraction, Pixel 11 Pro Deferred-Wi-Fi Sync, 6-Camera Web Editing Studio, and One-Tap Live-Cam Capture for a 2026 Model Y.**

`tesla-livecam` (`v0.4.0`) is a zero-external-runtime-dependency (`Python >=3.11` stdlib; `ffmpeg`/`ffprobe` optional on SBCs, used on workstations for live-stream adapters) production suite built for the **2026 Model Y (HW4)**:

1. **Zero-Dependency Lossless Last-~30s 6-Camera USB Extractor (`tesla-livecam clip30`)**:
   - Runs directly on a glovebox USB-gadget SBC (`lubaxe/glovebox` on **Radxa Cubie A7** or **Raspberry Pi Zero 2 W**) over USB-C & Wi-Fi with **zero `ffmpeg` dependency** and **no GPIO headers required**.
   - **v0.4.0 Power-Loss & Corrupt-Media Hardening:** Atomic clip/metadata/ledger writes with file `fsync()` + parent-directory `fsync()` + backup ledger recovery (`clip30_state.json.bak`) + automatic orphaned `.part.*.tmp` pruning after sudden glovebox power loss; bounded ISO-BMFF sample-table parsing (`stsz`/`stts`/`ctts`/`stsc` anti-OOM caps) and corrupt H.264 SEI/NAL frame isolation; and `tesla-livecam doctor [--sbc] [--usb-root <dir>] [--json]` pre-flight diagnostics.
   - Pure-Python ISO-BMFF / MP4 GOP-aligned slicer & 2-segment seam concatenator extracts the last `~30s` across all 6 HW4 cameras (`front` `2896x1876`, `back`/`left_repeater`/`right_repeater`/`left_pillar`/`right_pillar` `1448x938` — synchronized to `< 5 ms`) into `+faststart` MP4s (`ftyp | moov | mdat`) while preserving **100% of video bits**, Tesla `udta` city/street tags (`\xa9nam`/`\xa9cmt`), `ExportDash`-canonical `<event_id>/YYYY-MM-DD_HH-MM-SS-<camera>.mp4` + `event.json` naming, and **`0x424242` H.264 SEI Protobuf telemetry** (speed, gear, Autopilot state, steering, brake/blinkers, GPS, 3-axis acceleration).
   - Anchors on `event.json` `"timestamp"` (`t_out = min(t_end, t_trigger + 5s)`, `t_in = max(t_start, t_out - 30s)`) for `SavedClips` / `SentryClips`, or `[t_end - 30s, t_end]` for `RecentClips` (flat or `YYYY-MM-DD/` date subfolders).
2. **Pixel 11 Pro (512 GB) Local Staging & Deferred Home Wi-Fi Sync**:
   - Stages extracted ~30s bundles locally (`~65–110 MB` per 6-camera event — thousands of clips fit easily on a 512 GB Pixel 11 Pro) for **Syncthing-Fork**, **or** pushes directly over HTTP `PUT` / command to Android's randomized Wi-Fi Hotspot gateway auto-detected from `/proc/net/route` (`$GATEWAY_IP`), transferring `event.json` + `front` **first**, followed by the 5 secondary angles.
   - Once on Home Wi-Fi, the phone uploads staged bundles into `tesla-livecam serve` via streaming `PUT /ingest/<event_id>/<filename>` (up to 512 MiB chunked/streamed with `X-SHA256` verification & idempotent deduplication) or drops them into the watched inbox (`~/Videos/tesla-livecam-inbox/`). Already-`+faststart` clips are never double-remuxed.
3. **Synchronized 6-Camera Web Studio & Lossless In/Out Trimmer (`tesla-livecam serve`)**:
   - Open `http://<workstation>:8787/` later from any browser to select any synced 6-camera event, inspect the **`0x424242` SEI Telemetry HUD** (peak mph, gear, Autopilot state, GPS, peak m/s²), play/scrub all 6 camera angles locked in sync (`-0.75s` / `+0.75s` GOP step, `0.5x`/`1x`/`2x`, grid or solo focus), set **In / Out** trim points, and export a **lossless trimmed 6-camera bundle** (`+faststart`, SEI-preserving) + multi-lane synchronized **FCPXML v1.10** timeline for DaVinci Resolve, Final Cut Pro, and Premiere Pro.
4. **One-Tap Live-Cam Capture & Durable Auto-Upload**:
   - Also supports immediate remote Sentry Mode Live Camera capture via Android `adb` (`method = "pull"`), `stream` (RTSP/V4L2/`go2rtc`), `command`, or `fixture`, backed by a crash-safe SQLite WAL upload queue (`local_dir`, `gdrive`, `http`, `command`) and once-daily prerequisite reminders.

---

## Quickstart

```bash
# Install CLI globally with uv (or run from checkout via PYTHONPATH=src python3 -m tesla_livecam.cli)
uv tool install --force .

# 1. Create ~/.config/tesla-livecam/config.toml and working/inbox directories
tesla-livecam init

# 2. Slice a lossless ~30s 6-camera +faststart bundle from a Tesla USB drive or folder (zero ffmpeg needed!)
tesla-livecam clip30 --once \
  --usb-root /mnt/teslacam \
  --out-dir ~/Videos/tesla-clip30-outbox \
  --duration 30 --post-pad 5

# 3. Ingest staged Pixel 11 Pro bundles from ~/Videos/tesla-livecam-inbox (or explicit --path)
tesla-livecam ingest

# 4. Launch the 6-Camera Web Editing Studio & streaming PUT /ingest server (http://127.0.0.1:8787/)
tesla-livecam serve
```

---

## End-to-End 2026 Model Y USB -> Pixel 11 Pro -> Home Wi-Fi Architecture

| Stage | Where It Runs | What Happens |
| :--- | :--- | :--- |
| **1. In-Car USB Capture & ~30s Slice** | USB-C SBC in glovebox (`lubaxe/glovebox` on Radxa Cubie A7 / Pi Zero 2 W) | Vehicle writes raw 6-camera H.264 segments to USB gadget; `tesla-livecam clip30 --watch` slices the last `~30s` (`event.json` trigger + `5s` post-pad) across all 6 cameras into `+faststart` MP4s (`front` first) with zero `ffmpeg` dependency. |
| **2. Wireless Transfer to Pixel 11 Pro (512 GB)** | SBC -> Pixel 11 Pro over Wi-Fi Hotspot / Syncthing-Fork | `Syncthing-Fork` syncs `<out_dir>/<event_id>/` directly to phone storage, **or** `clip30` streams HTTP `PUT` to `/proc/net/route` hotspot `$GATEWAY_IP` (`event.json` + `*-front.mp4` first, then 5 secondary cameras). All clips buffer locally on the 512 GB phone with zero cellular data usage. |
| **3. Deferred Home Wi-Fi Upload** | Pixel 11 Pro -> Linux Workstation (`tesla-livecam serve`) | When Pixel 11 Pro joins Home Wi-Fi, FolderSync / Syncthing drops bundles into `~/Videos/tesla-livecam-inbox/` **or** `contrib/sbc/pixel-home-wifi-upload.sh` streams `PUT /ingest/<event_id>/<filename>` with `X-SHA256` verification & deduplication. |
| **4. 6-Camera Web Studio & NLE Export** | Browser (`GET /`) -> DaVinci Resolve / FCP / Premiere / `ExportDash` | Scrub all 6 cameras in sync, inspect `0x424242` SEI speed/gear/AP/GPS telemetry, set lossless In/Out trim points, and export `+faststart` trimmed bundles + multi-camera **FCPXML v1.10** (`.fcpxml`). |

See [`docs/SETUP.md`](docs/SETUP.md) and [`contrib/sbc/`](contrib/sbc/) for complete SBC systemd service units, `lubaxe/glovebox` post-snapshot hooks, Pixel 11 Pro deferred Home Wi-Fi upload scripts, Live-Cam `adb`/`stream` adapters, and storage backends (`local_dir`, `gdrive`, `http`, `command`).

---

## CLI Reference & Exit Codes

Global options (accepted before or after the subcommand):
- `--config <path>`: Explicit TOML config file (overrides `TESLA_LIVECAM_CONFIG` and `~/.config/tesla-livecam/config.toml`).
- `--json`: Emit machine-readable JSON to `stdout`.

Subcommands:
- `tesla-livecam init [--force]` — Write default `config.toml` and create `recordings_dir`, `inbox_dir`, and `state_dir`.
- `tesla-livecam clip30 [--usb-root <dir>] [--out-dir <dir>] [--duration 30] [--post-pad 5] [--source-mode auto|events|saved|sentry|recent] [--include-recent] [--latest-only] [--cameras front,back,...] [--push-url <tpl>] [--gateway-port <port>] [--push-command <cmd>] [--once | --watch]` — Losslessly slice & stitch ~30s 6-camera `+faststart` bundles from Tesla USB media and optionally push to Pixel 11 Pro.
- `tesla-livecam ingest [--inbox <dir>] [--path <dir_or_mp4>] [--event-id <id>] [--keep-inbox] [--no-upload]` — Ingest staged 6-camera bundles from watched inbox or an explicit path without double-remuxing `+faststart` clips.
- `tesla-livecam capture [--adapter <name>] [--duration <sec>] [--camera <angle>] [--note <text>] [--no-upload]` — Capture Live-Cam view (`adb`, `stream`, `command`, `fixture`), validate, package, and upload. Camera presets: `all`, `front`, `back`, `left_repeater`, `right_repeater`, `left_pillar`, `right_pillar`, `rear`, `cabin`.
- `tesla-livecam status [--status <filter>] [--limit <n>]` — Show queue counts and recent jobs.
- `tesla-livecam retry [--include-failed] [--id <job_id>]` — Recover interrupted uploads, retry due jobs, and evaluate once-daily prerequisite reminders.
- `tesla-livecam serve [--host <ip>] [--port <port>]` — Run the 6-Camera Web Editing Studio, streaming `PUT /ingest` endpoint, watched inbox scanner, Range media streamer, and background retry loop.
- `tesla-livecam doctor [--sbc] [--usb-root <dir>] [--json]` — Pre-flight check validating environment, toolchain (`ffmpeg`/`ffprobe` optional in `--sbc` mode for Radxa Cubie A7), disk space, read-only USB mount/TeslaCam layout, orphaned `.part.*.tmp` files, capture adapter, and storage backend.

### Exit Codes

| Code | Meaning |
| :---: | :--- |
| `0` | Success |
| `1` | General runtime error, `QueueError`, or `doctor` required check failed |
| `2` | Invalid CLI arguments or `ConfigError` |
| `3` | Capture, USB extraction, ingest checksum, or media validation failed |
| `4` | Media saved/extracted locally, but phone push or storage upload queued for retry |

---

## 6-Camera Web Studio & HTTP API (`tesla-livecam serve`)

When `server.auth_token` is set:
- `PUT /ingest/<event_id>/<filename>`, `POST /ingest/scan`, `POST /events/<event_id>/trim`, `POST /jobs/<id>/trim`, `POST /trigger`, and `POST /retry` require `Authorization: Bearer <token>` or `X-Tesla-Livecam-Token: <token>`.
- `GET` / `HEAD /media/<job_id>`, `GET /fcpxml/<job_id>`, and `GET /events/<event_id>/fcpxml` accept `Authorization: Bearer <token>`, `X-Tesla-Livecam-Token: <token>`, or `?token=<token>`.
- JSON `POST` bodies are capped at 64 KiB (`413` if larger), while streaming `PUT /ingest/<event_id>/<filename>` streams directly to disk up to **512 MiB** (`Content-Length` or `Transfer-Encoding: chunked`).

Routes:
- `GET /` -> **Tesla Live-Cam & 6-Camera USB Studio** Web UI (synchronized 6-camera playback & GOP scrubbing, `0x424242` SEI Telemetry HUD, lossless In/Out trimmer, FCPXML export, inbox scanner, and One-Tap Live-Cam capture deck).
- `GET /manifest.webmanifest` -> Web App Manifest for mobile/desktop Add-to-Home-Screen.
- `GET /events?limit=<1..200>` -> Multi-camera event bundles with per-camera Range media URLs, `event.json` / `udta` location tags, and `0x424242` SEI telemetry summaries.
- `GET /events/<event_id>` -> Detailed multi-camera event record (`404` if unknown).
- `GET /events/<event_id>/fcpxml` -> Download synchronized 6-lane FCPXML v1.10 timeline for `<event_id>`.
- `POST /events/<event_id>/trim` -> JSON `{"start_seconds": 5.0, "end_seconds": 22.5, "cameras": ["front", "left_repeater"], "note": "..."}` -> Losslessly slices GOP-synchronized `+faststart` trimmed bundle preserving `0x424242` SEI + `event.json` + multicam `.fcpxml`.
- `POST /jobs/<id>/trim` -> JSON `{"start_seconds": 2.0, "end_seconds": 12.0, "note": "..."}` -> Losslessly trims a single job + `.fcpxml`.
- `PUT /ingest/<event_id>/<filename>` -> Streamed upload of `<YYYY-MM-DD_HH-MM-SS>-<camera>.mp4`, `event.json`, or `thumb.png` with optional `X-SHA256` verification (`200` if deduplicated, `201` created/uploaded, `202` queued for downstream retry).
- `POST /ingest/scan` -> Immediately scan `general.inbox_dir` (`~/Videos/tesla-livecam-inbox/`).
- `GET /jobs`, `GET /jobs/<id>`, `GET /media/<job_id>` (`200`/`206` HTTP Range), `GET /fcpxml/<job_id>`, `POST /trigger`, `POST /retry`, `GET /readiness`, `GET /health`.

---

## License

Licensed under the **GNU General Public License v3.0 or later** (`GPL-3.0-or-later`). See [`LICENSE`](LICENSE).
