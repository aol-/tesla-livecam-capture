# Setup Guide: 2026 Model Y 6-Camera USB ~30s Pipeline, Pixel 11 Pro Sync, Web Studio & Live-Cam

This guide covers all vehicle, glovebox SBC (`lubaxe/glovebox` on **Radxa Cubie A7**), Pixel 11 Pro (512 GB deferred-Wi-Fi buffer), 6-Camera Web Studio, Live-Cam capture adapter, storage, and daemon setup steps for `tesla-livecam` (`v0.4.0`) with a **2026 Model Y**.

---

## 0. High-Quality 6-Camera ~30s USB -> Pixel 11 Pro -> Home Wi-Fi Studio Workflow

Because remote Sentry Mode Live Camera streams low-bitrate WebRTC video, full-resolution **2026 Model Y (HW4)** footage (`front` `2896x1876` + 5 surround cameras `1448x938` with embedded `0x424242` H.264 SEI telemetry and `udta` city/street tags) comes from the glovebox USB drive:

1. **Glovebox USB-Gadget SBC (`Radxa Cubie A7` or `Raspberry Pi Zero 2 W` running `lubaxe/glovebox`)**:
   - Uses the standard USB-C gadget port and onboard Wi-Fi on the **Radxa Cubie A7** — **no GPIO headers or soldering required**.
   - Copy the `tesla-livecam` folder (`src/tesla_livecam/`) onto the SBC at `/opt/tesla-livecam/src` (requires only `python3 >= 3.11` stdlib — **no `ffmpeg` installation needed**).
   - Run `tesla-livecam doctor --sbc --usb-root /mnt/teslacam` on the **Radxa Cubie A7** to verify Python runtime, zero-`ffmpeg` `mp4_slice` readiness, outbox/state disk space, orphaned temp cleanup status, USB mount layout, and `/proc/net/route` hotspot gateway detection before driving.
   - Enable `contrib/sbc/tesla-clip30-watch.service` (or invoke `contrib/sbc/glovebox-post-snapshot.sh` from your USB snapshot hook).
   - When you tap the Dashcam Save icon, honk, or trigger Sentry Mode, `tesla-livecam clip30` slices the last `~30s` (`t_trigger + 5s` post-pad, stitching seamlessly across 1-minute segment boundaries) into `<out_dir>/<event_id>/YYYY-MM-DD_HH-MM-SS-<camera>.mp4` (`+faststart`, `front` + `event.json` first).
2. **Wireless Transfer to Pixel 11 Pro (512 GB Local Storage)**:
   - **Recommended (Zero-IP-Config): Syncthing-Fork**: Point Syncthing on the SBC at `out_dir` (`/var/lib/tesla-livecam/outbox`) and **Syncthing-Fork** on your Pixel 11 Pro at `/storage/emulated/0/TeslaClip30` (set to Wi-Fi / Hotspot only). Because `clip30` writes via hidden `.<name>.part.<pid>.tmp` + `fsync()` + `os.replace()` and writes `event.json` + `*-front.mp4` first, your primary 4K front clip arrives on the phone within seconds even across Android 11–17's randomized `192.168.<random>.0/24` hotspot subnets.
   - **Alternative: Direct Hotspot Gateway HTTP PUT**: `clip30` automatically detects the Pixel 11 Pro's randomized hotspot IP from `/proc/net/route` (`{gateway_ip}` / `$GATEWAY_IP`) when configured with `--push-url "http://{gateway_ip}:8080/TeslaClip30/{event_id}/{filename}"` or `--gateway-port 8787`.
3. **Deferred Home Wi-Fi Upload to Linux Workstation (`tesla-livecam serve`)**:
   - All ~30s 6-camera bundles (`~70–110 MB` each) buffer locally on your 512 GB Pixel 11 Pro with zero mobile data usage.
   - Configure **FolderSync** / **Syncthing-Fork** on the Pixel 11 Pro (SSID-restricted to your Home Wi-Fi) to drop `<event_id>/` folders into `~/Videos/tesla-livecam-inbox/` on your Linux workstation — **or** run `contrib/sbc/pixel-home-wifi-upload.sh` in Termux/Tasker to stream `PUT http://<workstation>:8787/ingest/<event_id>/<filename>` with `X-SHA256` verification.
4. **Edit Anytime in the Synchronized 6-Camera Web Studio (`http://<workstation>:8787/`)**:
   - Select any synced event in your browser, scrub all 6 cameras in lockstep, inspect `0x424242` SEI speed/gear/Autopilot/GPS telemetry, set In/Out trim markers, and export lossless `+faststart` trimmed clips + multi-camera **FCPXML v1.10** sidecars (`ExportDash`-compatible directory structure preserved end-to-end).

---

## 1. One-Time 2026 Model Y & Tesla Account Setup

Tesla Sentry Mode Live Camera streams end-to-end encrypted video over Tesla's **Hermes / WebRTC** protocol directly to the authenticated Tesla mobile app. Because Tesla's Fleet API does not expose a public live-camera video endpoint, `tesla-livecam` captures the live view from either:
- an Android phone running the Tesla app (`adb` adapter), or
- a local stream/HDMI/`go2rtc` bridge (`stream` or `command` adapter).

Before capturing from your vehicle, complete these one-time Tesla prerequisites:

1. **Tesla Premium Connectivity**: Ensure the 2026 Model Y has an active **Premium Connectivity** subscription (required by Tesla for remote Live Camera viewing over cellular/Wi-Fi).
2. **Enable Sentry Mode**: On the 2026 Model Y touchscreen, open **Controls > Safety > Sentry Mode** and turn it **ON** (you may keep *Exclude Home* / *Exclude Work* off if you want to trigger Live-Cam while parked there).
3. **Enable Live Camera Viewing**: On the vehicle touchscreen under **Controls > Safety > Sentry Mode**, enable **View Live Camera via Mobile App**.
4. **Verify in the Tesla Mobile App**: Park and lock the car (or trigger Sentry Standby), open the Tesla app, go to **Safety & Drivers > Sentry Mode > View Live Camera**, and confirm all exterior/cabin camera feeds render cleanly.

---

## 2. Capture Adapter Setup

Edit `~/.config/tesla-livecam/config.toml` (created by `tesla-livecam init`).

### Option A: Android Phone via ADB (`adapter = "adb"`) — Recommended

Uses Android's built-in `screenrecord` over USB or Wireless ADB. As of `v0.2.0`, `method = "pull"` is the **default** because Android's on-device `MPEG4Writer` preserves variable-frame-rate (VFR) presentation timestamps accurately on WebRTC Live-Cam feeds (whereas raw Annex-B `exec-out` can play back sped up when muxed). `pull` records to a unique temporary file on `/sdcard` and always removes it in a `finally` cleanup block; `exec-out` remains supported if explicitly configured.

You can also enable `launch_tesla_app = true` so `tesla-livecam` automatically foregrounds `com.teslamotors.tesla` via ADB before `screenrecord` starts.

1. **Install ADB on Linux**:
   ```bash
   # Arch Linux
   sudo pacman -S android-tools
   # Debian / Ubuntu
   sudo apt install adb
   ```
2. **Enable Developer Options on Android**:
   - Open **Settings > About phone** and tap **Build number** 7 times.
   - Open **Settings > System > Developer options**.
3. **Authorize USB or Wireless Debugging**:
   - **USB**: Enable **USB debugging**, plug in your phone, and accept the *"Allow USB debugging?"* prompt.
   - **Wireless Debugging (Android 11+)**: Enable **Wireless debugging**, tap **Pair device with pairing code**, and run:
     ```bash
     adb pair <phone-ip>:<pair-port>
     adb connect <phone-ip>:<connect-port>
     ```
4. **Verify authorization**:
   ```bash
   adb devices
   # Expected: <serial-or-ip:port>    device
   ```
5. **Configure `config.toml`**:
   ```toml
   [capture]
   adapter = "adb"
   duration_seconds = 15       # Android screenrecord hard limit: 1..180 seconds
   keep_audio = true           # Preserve audio (AAC 128k) when present; safe on video-only inputs
   # Optional crop/rotate if phone UI bars or portrait orientation need cleanup:
   # video_filter = "crop=1920:1080:0:0"

   [capture.adb]
   adb_bin = "adb"
   serial = ""                 # Required only if >1 ADB device is connected
   method = "pull"             # "pull" (default, accurate VFR timestamps) | "exec-out"
   launch_tesla_app = false    # Set true to auto-foreground com.teslamotors.tesla before capture
   bit_rate = 8000000
   size = ""                   # Optional e.g. "1280x720"
   ```

> **Important Android Limit**: `screenrecord` enforces a hard maximum duration of **180 seconds** (`3` minutes). `tesla-livecam` rejects `duration > 180` upfront with an actionable `ConfigError`.

### Option B: Local Stream / WebRTC Bridge / Capture Card (`adapter = "stream"`)

Use `stream` if you feed the Tesla Live-Cam view into a local RTSP/HTTP/HLS stream (for example via `go2rtc`, an HDMI USB capture card at `/dev/video0`, or an IP stream). When `capture.keep_audio = true` (default), `tesla-livecam` maps optional audio (`-map 0:v:0 -map 0:a?`) and encodes AAC 128k while succeeding cleanly on video-only streams:

```toml
[capture]
adapter = "stream"
duration_seconds = 30
keep_audio = true

[capture.stream]
url = "rtsp://127.0.0.1:8554/tesla-livecam"   # or "/dev/video0"
input_format = ""                              # e.g. "v4l2" for /dev/video0, "rtsp" for RTSP
input_args = []                                # e.g. ["-rtsp_transport", "tcp"]
reencode = false                               # set true if input needs transcoding to H.264/MP4
```

### Option C: Custom Capture Command (`adapter = "command"`)

Run any custom capture tool (e.g., `wf-recorder` on Wayland or a custom script) writing to `{output_path}`:

```toml
[capture]
adapter = "command"
duration_seconds = 20

[capture.command]
argv = ["my-livecam-grab", "--out", "{output_path}", "--seconds", "{duration}"]
timeout_seconds = 120
```

Available placeholders: `{output_path}`, `{duration}`, `{vehicle}`, `{timestamp}`.

---

## 3. Audio, Camera Angles & FCPXML v1.10 NLE Workflow

Every capture automatically packages NLE-ready metadata:
- **Audio Preservation (`capture.keep_audio = true`)**: Preserves Live-Cam / ambient / voice audio as AAC `128k` while succeeding cleanly if the source has no audio track. Set `keep_audio = false` to strip audio (`-an`).
- **MP4 Container Metadata**: Embeds standard `title`, `artist` (`general.vehicle`), `creation_time`, and `comment` (`camera=...; adapter=...; note=...`) tags directly into the `.mp4` so DaVinci Resolve, Kdenlive, Premiere Pro, and Final Cut Pro populate Media Pool columns automatically.
- **Camera Angle Tag (`--camera`)**: Tag captures with `--camera` on the CLI or `"camera"` in `POST /trigger` (presets: `all`, `front`, `rear`, `left_pillar`, `right_pillar`, `cabin`, default `"all"`).
- **FCPXML v1.10 Sidecar (`storage.generate_fcpxml = true`)**: Writes a companion `<stem>.fcpxml` clip + marker + keyword XML alongside the `.mp4` and `.json`, and uploads it when `storage.upload_sidecar = true`. Import the `.fcpxml` directly into DaVinci Resolve / Final Cut Pro / Premiere Pro to bring in the clip with vehicle, camera angle, and scene note markers intact.

---

## 4. Storage Backend Setup

### Option A: Local Editing Folder or Mounted NAS (`backend = "local_dir"` — Default)

Atomically writes `.mp4`, `.json`, and `.fcpxml` sidecars via `.part.<pid>.tmp` + `fsync()` + SHA-256 verification + `os.replace()` so your NLE never reads a half-written file:

```toml
[storage]
backend = "local_dir"
upload_sidecar = true
generate_fcpxml = true

[storage.local_dir]
dest_dir = "~/Videos/tesla-livecam-edit"   # or e.g. "/mnt/nas/Tesla/LiveCam"
```

### Option B: Google Drive (`backend = "gdrive"`)

Uses the `gdrive` CLI (`gdrive mutate upload <file> [--parent <folder_id>] --json`):

1. **Authenticate `gdrive`** (one-time):
   ```bash
   gdrive auth login
   gdrive auth status
   ```
2. **Optional target folder ID**: Open your destination Google Drive folder in a browser and copy the ID from `https://drive.google.com/drive/folders/<FOLDER_ID>`.
3. **Configure `config.toml`**:
   ```toml
   [storage]
   backend = "gdrive"
   upload_sidecar = true
   generate_fcpxml = true

   [storage.gdrive]
   gdrive_bin = "gdrive"
   folder_id = "your_google_drive_folder_id"
   timeout_seconds = 300
   ```
4. Run `tesla-livecam doctor` to verify `gdrive` is found and logged in.

### Option C: HTTP / WebDAV / Presigned URL (`backend = "http"`)

Streams the `.mp4` (and `.json` / `.fcpxml` best-effort when `upload_sidecar = true`) over HTTP `PUT` or `POST` using `Content-Length` and optional `Authorization: Bearer <token>`:

```toml
[storage]
backend = "http"
# IMPORTANT: Set upload_sidecar = false when uploading to single-object presigned URLs
# (such as S3/R2/GCS presigned PUT URLs) that only authorize a single object key.
upload_sidecar = true
generate_fcpxml = true

[storage.http]
url = "https://nas.example.local/webdav/tesla-livecam/{filename}"
method = "PUT"
bearer_token = ""             # or export TESLA_LIVECAM_HTTP_TOKEN="..."
timeout_seconds = 120
expected_statuses = [200, 201, 204]
```

If `{filename}` is omitted from `storage.http.url`, `tesla-livecam` appends `/{filename}` to the URL path. When `upload_sidecar = true`, `.json` (`application/json`) and `.fcpxml` (`application/xml; charset=utf-8`) are uploaded best-effort after the `.mp4` succeeds.

### Option D: `rclone` / `scp` / Custom Command (`backend = "command"`)

```toml
[storage]
backend = "command"

[storage.command]
argv = ["rclone", "copyto", "{file_path}", "gdrive:Tesla/LiveCam/{filename}"]
timeout_seconds = 300
```

Available placeholders: `{file_path}`, `{filename}`, `{sidecar_path}`, `{fcpxml_path}`, `{camera}`, `{sha256}`, `{vehicle}`.

---

## 5. Once-Daily Prerequisite Reminders & Webhook Alerts

`tesla-livecam serve` and `tesla-livecam retry` automatically check manual setup prerequisites (e.g., whether `capture.adapter` is still `"fixture"`, `adb` is missing/unauthorized, or `gdrive` is unauthenticated) and persist state in `<state_dir>/prereq_reminders.json`:
- **Throttled**: Sends at most **one alert every 24 hours** while prerequisites remain pending.
- **Auto-suppressed + Cleared Confirmation**: Stops reminding as soon as all prerequisites pass, and emits a one-time `"Tesla Live-Cam Ready"` alert on transition from pending to ready.

To receive alerts in Discord or Slack in addition to `notify-send`, configure `general.webhook_url` (or `export TESLA_LIVECAM_WEBHOOK_URL="..."`):

```toml
[general]
notify = true
webhook_url = "https://discord.com/api/webhooks/..."   # or Slack incoming webhook URL
```

---

## 6. One-Action Daily Triggers & One-Tap Web Control Deck

### Desktop Launcher & GNOME Custom Keyboard Shortcut

1. Install the desktop entry:
   ```bash
   install -Dm644 contrib/tesla-livecam.desktop ~/.local/share/applications/tesla-livecam.desktop
   ```
2. Bind a global shortcut in **GNOME Settings > Keyboard > Keyboard Shortcuts > Custom Shortcuts**:
   - **Name**: `Capture Tesla Live-Cam`
   - **Command**: `tesla-livecam capture`
   - **Shortcut**: e.g. `Super+Shift+T`

When `general.notify = true`, `notify-send` displays a toast on completion or if an upload is queued for automatic retry.

### Background HTTP Server, One-Tap Web Control Deck & Retry Timer (`systemd --user`)

Run `tesla-livecam serve` in the background so your phone or desktop can open the **One-Tap Live-Cam Studio** Web UI at `http://<host>:8787/` (supports **Add to Home Screen** via `/manifest.webmanifest`, one-tap capture presets, camera angle selection, readiness status, one-tap retry, and Range-scrubbable `<video>` previews) and enable the periodic retry catch-up timer:

```bash
mkdir -p ~/.config/systemd/user
cp contrib/tesla-livecam.service \
   contrib/tesla-livecam-retry.service \
   contrib/tesla-livecam-retry.timer \
   ~/.config/systemd/user/

systemctl --user daemon-reload
systemctl --user enable --now tesla-livecam.service
systemctl --user enable --now tesla-livecam-retry.timer

# Check status and logs:
systemctl --user status tesla-livecam.service
journalctl --user -u tesla-livecam.service -f
```

### Phone HTTP Shortcut (iOS Shortcuts / Android Tasker)

1. Set a strong token in `config.toml`:
   ```toml
   [server]
   host = "0.0.0.0"            # or Tailscale/LAN IP (keep 127.0.0.1 for local-only)
   port = 8787
   auth_token = "replace-with-a-random-secret-token"
   retry_interval_seconds = 60
   ```
2. Either open `http://<your-linux-host>:8787/` in your phone browser (enter the bearer token once; stored in `sessionStorage`, and add to Home Screen), **or** create an iOS Shortcut / Android Tasker HTTP Request action:
   - **Method**: `POST`
   - **URL**: `http://<your-linux-host>:8787/trigger`
   - **Headers**:
     - `Authorization: Bearer replace-with-a-random-secret-token`
     - `Content-Type: application/json`
   - **Body**: `{"duration": 20, "camera": "front", "async": true}`

Use `"async": true` for instant `202 Accepted` feedback on your phone while the Linux host completes capture, normalization, validation, FCPXML packaging, and auto-upload in the background.

---

## 7. Troubleshooting

Run `tesla-livecam doctor` anytime to diagnose issues:
- **`ffmpeg`/`ffprobe` not found**: Install `ffmpeg` or set `capture.ffmpeg_bin` / `capture.ffprobe_bin`.
- **ADB device `unauthorized`**: Unlock your Android screen and accept the RSA fingerprint prompt, then re-run `adb devices`.
- **`gdrive` not logged in**: Run `gdrive auth login` and verify with `gdrive auth status`.
- **Uploads stuck in `pending_retry`**: Check `tesla-livecam status`, verify network/destination, and run `tesla-livecam retry` (or `tesla-livecam retry --include-failed` after exhausting `max_attempts`).
