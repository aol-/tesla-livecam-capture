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

is_temp_name() {
  local name="$1"
  local lower="${name,,}"
  [[ "${name}" == .* || "${name}" == ~* || "${lower}" == *.tmp || "${lower}" == *.part || "${lower}" == *.part.* || "${lower}" == *.syncthing.* ]]
}

upload_one() {
  local event_id="$1"
  local file_path="$2"
  local filename
  filename="$(basename "${file_path}")"
  is_temp_name "${filename}" && return 0
  if [[ ! -s "${file_path}" ]]; then
    echo "Skipping empty file: ${file_path}" >&2
    return 0
  fi

  local sha
  sha="$(sha256sum "${file_path}" | awk '{print $1}')"
  local ctype="video/mp4"
  if [[ "${filename}" == "event.json" ]]; then
    ctype="application/json"
  elif [[ "${filename}" == "thumb.png" ]]; then
    ctype="image/png"
  fi

  local -a auth_args=()
  if [[ -n "${AUTH_TOKEN}" ]]; then
    auth_args=(-H "Authorization: Bearer ${AUTH_TOKEN}")
  fi

  curl -fsSL -X PUT \
    --connect-timeout "${TESLA_UPLOAD_CONNECT_TIMEOUT:-10}" \
    --max-time "${TESLA_UPLOAD_MAX_TIME:-180}" \
    --retry "${TESLA_UPLOAD_RETRIES:-2}" \
    --retry-delay 2 \
    --retry-connrefused \
    -H "Expect:" \
    -H "Content-Type: ${ctype}" \
    -H "X-SHA256: ${sha}" \
    ${auth_args[@]+"${auth_args[@]}"} \
    --upload-file "${file_path}" \
    "${WORKSTATION_URL%/}/ingest/${event_id}/${filename}" >/dev/null

  if [[ "${REMOVE_AFTER_UPLOAD}" == "1" ]]; then
    rm -f "${file_path}"
  fi
}

shopt -s nullglob
for event_dir in "${STAGING_DIR}"/*/; do
  event_id="$(basename "${event_dir}")"
  is_temp_name "${event_id}" && continue

  uploaded_any=0

  # 1. event.json + front camera FIRST
  if [[ -f "${event_dir}/event.json" ]]; then
    upload_one "${event_id}" "${event_dir}/event.json"
    uploaded_any=1
  fi
  for front_mp4 in "${event_dir}"/*-front.mp4; do
    upload_one "${event_id}" "${front_mp4}"
    uploaded_any=1
  done

  # 2. Remaining 5 canonical camera angles + optional thumb.png
  for cam in back left_repeater right_repeater left_pillar right_pillar; do
    for clip_mp4 in "${event_dir}"/*-"${cam}".mp4; do
      upload_one "${event_id}" "${clip_mp4}"
      uploaded_any=1
    done
  done
  if [[ -f "${event_dir}/thumb.png" ]]; then
    upload_one "${event_id}" "${event_dir}/thumb.png"
    uploaded_any=1
  fi

  # Remove event_dir ONLY if completely empty (never delete in-flight .syncthing.*.tmp files!)
  if [[ "${REMOVE_AFTER_UPLOAD}" == "1" ]]; then
    rmdir "${event_dir}" 2>/dev/null || true
  fi
  if [[ "${uploaded_any}" == "1" ]]; then
    echo "Uploaded event bundle: ${event_id}"
  fi
done
