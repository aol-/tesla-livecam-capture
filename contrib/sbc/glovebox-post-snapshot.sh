#!/usr/bin/env bash
# Post-snapshot hook for lubaxe/glovebox (Radxa Cubie A7 / Raspberry Pi Zero 2 W).
# Runs with pure Python >=3.11 stdlib (zero ffmpeg dependency, no GPIO headers required)
# to slice the last ~30s across all 6 Tesla HW4 cameras into +faststart MP4s
# (preserving udta tags & 0x424242 SEI) and stages/pushes front + event.json first
# to Pixel 11 Pro over randomized hotspot DHCP.
set -euo pipefail

USB_ROOT="${1:-${TESLA_LIVECAM_CLIP30_USB_ROOT:-/mnt/teslacam}}"
OUT_DIR="${TESLA_LIVECAM_CLIP30_OUT_DIR:-/var/lib/tesla-livecam/outbox}"
STATE_DIR="${TESLA_LIVECAM_STATE_DIR:-/var/lib/tesla-livecam/state}"
REPO_SRC="${TESLA_LIVECAM_SRC:-/opt/tesla-livecam/src}"

if [[ ! -d "${USB_ROOT}" ]]; then
  echo "glovebox-post-snapshot: USB root not mounted or missing: ${USB_ROOT}" >&2
  exit 2
fi

mkdir -p "${OUT_DIR}" "${STATE_DIR}"

# Export $GATEWAY_IP from /proc/net/route if connected to Android randomized Wi-Fi Hotspot
if [[ -z "${GATEWAY_IP:-}" && -r /proc/net/route ]]; then
  GATEWAY_IP="$(PYTHONPATH="${REPO_SRC}" python3 -c 'from tesla_livecam.clip30 import detect_default_gateway_ip; print(detect_default_gateway_ip() or "")' 2>/dev/null || true)"
  export GATEWAY_IP
fi

PYTHONPATH="${REPO_SRC}" \
  TESLA_LIVECAM_STATE_DIR="${STATE_DIR}" \
  python3 -m tesla_livecam.cli clip30 \
    --once \
    --usb-root "${USB_ROOT}" \
    --out-dir "${OUT_DIR}" \
    --duration "${CLIP30_DURATION:-30}" \
    --post-pad "${CLIP30_POST_PAD:-5}" \
    --settle-ms "${CLIP30_SETTLE_MS:-250}"

# Best-effort filesystem sync for sudden vehicle 12V/USB-C power loss resilience
sync "${OUT_DIR}" "${STATE_DIR}" 2>/dev/null || sync 2>/dev/null || true
