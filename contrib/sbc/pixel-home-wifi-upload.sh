#!/usr/bin/env bash
# Deferred Home Wi-Fi uploader for Pixel 11 Pro (Termux / Tasker) -> Linux workstation.
# Streams staged 6-camera ~30s bundles (event.json & *-front.mp4 first) via
# PUT /ingest/<event_id>/<filename> with X-SHA256 verification and deduplication.
set -euo pipefail

STAGING_DIR="${TESLA_PHONE_STAGING_DIR:-${HOME}/storage/shared/TeslaClip30}"
WORKSTATION_URL="${TESLA_WORKSTATION_URL:?Set TESLA_WORKSTATION_URL (e.g. http://workstation.lan:8787)}"
AUTH_TOKEN="${TESLA_LIVECAM_SERVER_TOKEN:-}"
REMOVE_AFTER_UPLOAD="${TESLA_REMOVE_AFTER_UPLOAD:-0}"

if [[ ! -d "${STAGING_DIR}" ]]; then
  echo "Staging directory does not exist yet: ${STAGING_DIR}"
  exit 0
fi

upload_one() {
  local event_id="$1"
  local file_path="$2"
  local filename
  filename="$(basename "${file_path}")"
  local sha
  sha="$(sha256sum "${file_path}" | awk '{print $1}')"
  local ctype="video/mp4"
  [[ "${filename}" == "event.json" ]] && ctype="application/json"

  local -a auth_args=()
  if [[ -n "${AUTH_TOKEN}" ]]; then
    auth_args=(-H "Authorization: Bearer ${AUTH_TOKEN}")
  fi

  curl -fsSL -X PUT \
    -H "Content-Type: ${ctype}" \
    -H "X-SHA256: ${sha}" \
    "${auth_args[@]}" \
    --upload-file "${file_path}" \
    "${WORKSTATION_URL%/}/ingest/${event_id}/${filename}" >/dev/null
}

shopt -s nullglob
for event_dir in "${STAGING_DIR}"/*/; do
  event_id="$(basename "${event_dir}")"
  [[ "${event_id}" == .* ]] && continue

  # 1. event.json + front camera FIRST
  if [[ -f "${event_dir}/event.json" ]]; then
    upload_one "${event_id}" "${event_dir}/event.json"
  fi
  for front_mp4 in "${event_dir}"/*-front.mp4; do
    upload_one "${event_id}" "${front_mp4}"
  done

  # 2. Remaining 5 camera angles
  for cam in back left_repeater right_repeater left_pillar right_pillar; do
    for clip_mp4 in "${event_dir}"/*-"${cam}".mp4; do
      upload_one "${event_id}" "${clip_mp4}"
    done
  done

  if [[ "${REMOVE_AFTER_UPLOAD}" == "1" ]]; then
    rm -rf "${event_dir}"
  fi
  echo "Uploaded event bundle: ${event_id}"
done
