"""Environment and configuration diagnostics for tesla-livecam."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import urllib.parse
from pathlib import Path

from tesla_livecam.clip30 import ORPHAN_TEMP_FILE_RE, detect_default_gateway_ip
from tesla_livecam.config import AppConfig
from tesla_livecam.models import DoctorCheck
from tesla_livecam.queue import JobQueue

_MIN_FREE_FAIL_BYTES = 64 * 1024 * 1024    # 64 MiB hard floor
_MIN_FREE_WARN_BYTES = 512 * 1024 * 1024   # 512 MiB soft warning


def _resolve_executable(bin_spec: str) -> str | None:
    spec = bin_spec.strip()
    if not spec:
        return None
    if os.path.sep in spec or (os.path.altsep and os.path.altsep in spec):
        candidate = Path(spec).expanduser()
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
        return None
    return shutil.which(spec)


def _check_binary_version(
    name: str,
    bin_spec: str,
    flag: str,
    hint: str,
    *,
    required: bool = True,
) -> DoctorCheck:
    resolved = _resolve_executable(bin_spec)
    if not resolved:
        return DoctorCheck(
            name=name,
            status="fail" if required else "warn",
            required=required,
            detail=f"Executable {bin_spec!r} not found",
            hint=hint,
        )
    try:
        proc = subprocess.run(
            [resolved, flag],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (subprocess.TimeoutExpired, OSError) as exc:
        return DoctorCheck(
            name=name,
            status="fail" if required else "warn",
            required=required,
            detail=f"Failed running {resolved} {flag}: {exc}",
            hint=hint,
        )

    if proc.returncode != 0:
        return DoctorCheck(
            name=name,
            status="fail" if required else "warn",
            required=required,
            detail=f"{resolved} {flag} exited with code {proc.returncode}",
            hint=hint,
        )

    first_line = (proc.stdout or proc.stderr or "").splitlines()[0] if (proc.stdout or proc.stderr) else resolved
    return DoctorCheck(
        name=name,
        status="ok",
        required=required,
        detail=f"{resolved} ({first_line.strip()})",
    )


def _count_orphan_temps(roots: list[Path], max_depth: int = 2) -> list[Path]:
    found: list[Path] = []
    seen: set[Path] = set()
    for root in roots:
        if not root.is_dir():
            continue
        try:
            resolved = root.resolve()
        except OSError:
            resolved = root
        if resolved in seen:
            continue
        seen.add(resolved)

        def _scan(cur: Path, depth: int) -> None:
            try:
                entries = list(cur.iterdir())
            except OSError:
                return
            for entry in entries:
                name = entry.name
                if name.startswith(".syncthing."):
                    continue
                if entry.is_file() and ORPHAN_TEMP_FILE_RE.fullmatch(name):
                    found.append(entry)
                elif entry.is_dir() and not entry.is_symlink() and depth < max_depth:
                    _scan(entry, depth + 1)

        _scan(root, 0)
    return found


def _check_disk_space(paths: list[tuple[str, Path]]) -> DoctorCheck:
    details: list[str] = []
    worst = "ok"
    for label, p in paths:
        probe_dir = p if p.exists() else p.parent
        if not probe_dir.exists():
            continue
        try:
            usage = shutil.disk_usage(probe_dir)
        except OSError as exc:
            details.append(f"{label}=unreadable({exc})")
            if worst == "ok":
                worst = "warn"
            continue
        free_mb = usage.free / (1024 * 1024)
        details.append(f"{label}={free_mb:.0f}MiB free")
        if usage.free < _MIN_FREE_FAIL_BYTES:
            worst = "fail"
        elif usage.free < _MIN_FREE_WARN_BYTES and worst == "ok":
            worst = "warn"

    hint = None
    if worst == "fail":
        hint = "Free up disk space (<64 MiB available) before recording or slicing 6-camera clips."
    elif worst == "warn":
        hint = "Low disk headroom (<512 MiB free); prune old clips or confirm sync transfer."
    return DoctorCheck(
        name="disk_space",
        status=worst,
        required=True,
        detail=", ".join(details) if details else "No existing target directories to measure",
        hint=hint,
    )


def _check_usb_source(usb_raw: str, *, required: bool = False) -> DoctorCheck:
    cleaned = (usb_raw or "").strip()
    if not cleaned:
        return DoctorCheck(
            name="usb_source",
            status="warn" if required else "ok",
            required=False,
            detail="No [clip30].usb_root configured (pass --usb-root <dir> to inspect TeslaCam mount)",
            hint="Set [clip30].usb_root (e.g. /mnt/teslacam on Radxa Cubie A7) for glovebox clip30 extraction.",
        )
    root = Path(cleaned).expanduser()
    if not root.is_dir():
        return DoctorCheck(
            name="usb_source",
            status="fail" if required else "warn",
            required=required,
            detail=f"Tesla USB root not mounted or missing (read-only check): {root}",
            hint="Mount the glovebox TeslaCam filesystem (e.g. lubaxe/glovebox on Radxa Cubie A7) or pass --usb-root.",
        )
    teslacam_root = root / "TeslaCam" if (root / "TeslaCam").is_dir() else root
    subdirs = [d for d in ("SavedClips", "SentryClips", "RecentClips") if (teslacam_root / d).is_dir()]
    if subdirs:
        return DoctorCheck(
            name="usb_source",
            status="ok",
            required=required,
            detail=f"Read-only TeslaCam USB mount ready at {root} (folders: {', '.join(subdirs)})",
        )
    has_mp4 = False
    try:
        has_mp4 = any(e.is_file() and e.name.lower().endswith(".mp4") for e in root.iterdir())
    except OSError:
        pass
    if has_mp4:
        return DoctorCheck(
            name="usb_source",
            status="ok",
            required=required,
            detail=f"Direct Tesla clip folder ready at {root}",
        )
    return DoctorCheck(
        name="usb_source",
        status="warn",
        required=False,
        detail=f"Directory {root} exists but contains no TeslaCam/ subfolders or .mp4 segments yet",
        hint="Verify the vehicle has initialized TeslaCam/ (SavedClips, SentryClips, or RecentClips).",
    )


def _check_sbc_readiness(config: AppConfig, *, sbc_mode: bool) -> DoctorCheck:
    py_ver = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    gw_ip = detect_default_gateway_ip(preferred_iface=config.clip30.gateway_iface)
    out_dir = Path(config.clip30.out_dir).expanduser()
    out_note = f"out_dir={out_dir}"
    if sbc_mode:
        err = _check_writable_dir(out_dir)
        if err is not None:
            return DoctorCheck(
                name="sbc_readiness",
                status="fail",
                required=True,
                detail=f"Radxa Cubie A7 / SBC outbox {out_dir} is not writable: {err}",
                hint="Ensure clip30.out_dir exists and is writable by the tesla-clip30-watch service user.",
            )
    gw_note = f"hotspot_gateway={gw_ip}" if gw_ip else "hotspot_gateway=none"
    return DoctorCheck(
        name="sbc_readiness",
        status="ok",
        required=sbc_mode,
        detail=(
            f"Radxa Cubie A7 / SBC zero-ffmpeg stdlib mode ready "
            f"(Python {py_ver}, pure-Python mp4_slice/SEI active, no GPIO headers required, {out_note}, {gw_note})"
        ),
    )


def _check_writable_dir(path: Path) -> str | None:
    """Create directory if needed and verify write permission. Returns error string or None."""
    try:
        path.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path, prefix=".doctor_write_", delete=True):
            pass
        return None
    except OSError as exc:
        return str(exc)


def _check_capture_adapter(config: AppConfig) -> DoctorCheck:
    adapter = config.capture.adapter
    if adapter == "fixture":
        src = config.capture.fixture.source_path
        if src:
            src_path = Path(src).expanduser()
            if not src_path.is_file():
                return DoctorCheck(
                    name="capture_adapter",
                    status="fail",
                    required=True,
                    detail=f"Fixture source_path does not exist: {src_path}",
                    hint="Provide an existing .mp4 file or clear capture.fixture.source_path to use testsrc2.",
                )
            return DoctorCheck(
                name="capture_adapter",
                status="ok",
                required=True,
                detail=f"fixture (file: {src_path})",
            )
        return DoctorCheck(
            name="capture_adapter",
            status="ok",
            required=True,
            detail="fixture (synthetic ffmpeg testsrc2)",
        )

    if adapter == "adb":
        if config.capture.duration_seconds > 180:
            return DoctorCheck(
                name="capture_adapter",
                status="fail",
                required=True,
                detail=f"capture.duration_seconds={config.capture.duration_seconds} exceeds Android screenrecord 180s limit",
                hint="Set capture.duration_seconds <= 180 when using the adb adapter.",
            )
        adb_exe = _resolve_executable(config.capture.adb.adb_bin)
        if not adb_exe:
            return DoctorCheck(
                name="capture_adapter",
                status="fail",
                required=True,
                detail=f"ADB binary {config.capture.adb.adb_bin!r} not found",
                hint="Install android-tools (adb) and enable USB/Wireless Debugging on your Android phone.",
            )
        try:
            proc = subprocess.run(
                [adb_exe, "devices"],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        except (subprocess.TimeoutExpired, OSError) as exc:
            return DoctorCheck(
                name="capture_adapter",
                status="warn",
                required=True,
                detail=f"adb binary found ({adb_exe}), but 'adb devices' failed: {exc}",
                hint="Check adb server connectivity and phone USB/Wireless Debugging authorization.",
            )
        ready: list[str] = []
        not_ready: list[str] = []
        for line in proc.stdout.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("List of devices"):
                continue
            parts = stripped.split()
            if len(parts) >= 2:
                if parts[1] == "device":
                    ready.append(parts[0])
                else:
                    not_ready.append(f"{parts[0]}({parts[1]})")
        serial = config.capture.adb.serial.strip()
        if serial:
            if serial in ready:
                return DoctorCheck(
                    name="capture_adapter",
                    status="ok",
                    required=True,
                    detail=f"adb ({adb_exe}, device {serial} ready)",
                )
            return DoctorCheck(
                name="capture_adapter",
                status="warn",
                required=True,
                detail=f"adb ({adb_exe}) configured for serial {serial!r}, currently not ready (ready={ready}, other={not_ready})",
                hint="Connect the Android device and accept the USB/Wireless Debugging prompt.",
            )
        if len(ready) == 1:
            return DoctorCheck(
                name="capture_adapter",
                status="ok",
                required=True,
                detail=f"adb ({adb_exe}, device {ready[0]} ready)",
            )
        if len(ready) > 1:
            return DoctorCheck(
                name="capture_adapter",
                status="warn",
                required=True,
                detail=f"Multiple ADB devices connected ({ready}); set capture.adb.serial",
                hint="Set capture.adb.serial in config.toml to select one device.",
            )
        return DoctorCheck(
            name="capture_adapter",
            status="warn",
            required=True,
            detail=f"adb binary found ({adb_exe}), no authorized device attached (other={not_ready})",
            hint="Connect Android device with USB or Wireless Debugging enabled and authorized.",
        )

    if adapter == "stream":
        url = config.capture.stream.url.strip()
        if not url:
            return DoctorCheck(
                name="capture_adapter",
                status="fail",
                required=True,
                detail="capture.stream.url is empty",
                hint="Set capture.stream.url (e.g. rtsp://127.0.0.1:8554/tesla-livecam or /dev/video0).",
            )
        return DoctorCheck(
            name="capture_adapter",
            status="ok",
            required=True,
            detail=f"stream ({url})",
        )

    if adapter == "command":
        if not config.capture.command.argv:
            return DoctorCheck(
                name="capture_adapter",
                status="fail",
                required=True,
                detail="capture.command.argv is empty",
                hint="Configure capture.command.argv in config.toml.",
            )
        return DoctorCheck(
            name="capture_adapter",
            status="ok",
            required=True,
            detail=f"command ({config.capture.command.argv[0]})",
        )

    return DoctorCheck(
        name="capture_adapter",
        status="fail",
        required=True,
        detail=f"Unknown capture adapter: {adapter!r}",
    )


def _check_storage_backend(config: AppConfig) -> DoctorCheck:
    backend = config.storage.backend
    if backend == "local_dir":
        dest_dir = Path(config.storage.local_dir.dest_dir).expanduser()
        err = _check_writable_dir(dest_dir)
        if err is not None:
            return DoctorCheck(
                name="storage_backend",
                status="fail",
                required=True,
                detail=f"local_dir destination {dest_dir} is not writable: {err}",
                hint="Ensure storage.local_dir.dest_dir points to a writable directory.",
            )
        return DoctorCheck(
            name="storage_backend",
            status="ok",
            required=True,
            detail=f"local_dir writable ({dest_dir})",
        )

    if backend == "gdrive":
        gdrive_exe = _resolve_executable(config.storage.gdrive.gdrive_bin)
        if not gdrive_exe:
            return DoctorCheck(
                name="storage_backend",
                status="fail",
                required=True,
                detail=f"gdrive CLI {config.storage.gdrive.gdrive_bin!r} not found",
                hint="Install gdrive CLI and run 'gdrive auth login'.",
            )
        try:
            proc = subprocess.run(
                [gdrive_exe, "auth", "status"],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        except (subprocess.TimeoutExpired, OSError) as exc:
            return DoctorCheck(
                name="storage_backend",
                status="fail",
                required=True,
                detail=f"Failed running 'gdrive auth status': {exc}",
                hint="Run 'gdrive auth login' to authenticate Google Drive.",
            )
        combined = f"{proc.stdout}\n{proc.stderr}".strip()
        if proc.returncode != 0 or "not logged in" in combined.lower():
            return DoctorCheck(
                name="storage_backend",
                status="fail",
                required=True,
                detail=f"gdrive CLI not authenticated ({combined or f'exit {proc.returncode}'})",
                hint="Run 'gdrive auth login' to authenticate your Google Drive account.",
            )
        return DoctorCheck(
            name="storage_backend",
            status="ok",
            required=True,
            detail=f"gdrive authenticated ({gdrive_exe})",
        )

    if backend == "http":
        url = config.storage.http.url.strip()
        parsed = urllib.parse.urlsplit(url)
        if not url or parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
            return DoctorCheck(
                name="storage_backend",
                status="fail",
                required=True,
                detail=f"Invalid storage.http.url: {url!r}",
                hint="Set storage.http.url to an http:// or https:// upload endpoint.",
            )
        return DoctorCheck(
            name="storage_backend",
            status="ok",
            required=True,
            detail=f"http ({config.storage.http.method} {url})",
        )

    if backend == "command":
        if not config.storage.command.argv:
            return DoctorCheck(
                name="storage_backend",
                status="fail",
                required=True,
                detail="storage.command.argv is empty",
                hint="Configure storage.command.argv in config.toml.",
            )
        return DoctorCheck(
            name="storage_backend",
            status="ok",
            required=True,
            detail=f"command ({config.storage.command.argv[0]})",
        )

    return DoctorCheck(
        name="storage_backend",
        status="fail",
        required=True,
        detail=f"Unknown storage backend: {backend!r}",
    )


def run_doctor(
    config: AppConfig,
    *,
    sbc_mode: bool = False,
    usb_root_override: str | None = None,
) -> list[DoctorCheck]:
    """Run environment, media toolchain, SBC/USB pre-flight, disk, queue, capture, and storage checks."""
    checks: list[DoctorCheck] = []

    if config.config_file_exists and config.config_file_path is not None:
        checks.append(
            DoctorCheck(
                name="config",
                status="ok",
                required=True,
                detail=f"Loaded config from {config.config_file_path}",
            )
        )
    else:
        checks.append(
            DoctorCheck(
                name="config",
                status="warn",
                required=True,
                detail=f"Using built-in defaults (no config file at {config.config_file_path})",
                hint="Run 'tesla-livecam init' to generate a persistent config.toml.",
            )
        )

    checks.append(
        _check_binary_version(
            name="ffmpeg",
            bin_spec=config.capture.ffmpeg_bin,
            flag="-version",
            hint="Install ffmpeg for workstation live-cam capture (optional in --sbc zero-ffmpeg clip30 mode).",
            required=not sbc_mode,
        )
    )
    checks.append(
        _check_binary_version(
            name="ffprobe",
            bin_spec=config.capture.ffprobe_bin,
            flag="-version",
            hint="Install ffprobe (part of ffmpeg) for workstation capture (optional in --sbc zero-ffmpeg clip30 mode).",
            required=not sbc_mode,
        )
    )

    cap_check = _check_capture_adapter(config)
    if sbc_mode:
        cap_check = DoctorCheck(
            name=cap_check.name,
            status=cap_check.status if cap_check.status != "fail" else "warn",
            required=False,
            detail=cap_check.detail,
            hint=cap_check.hint,
        )
    checks.append(cap_check)

    recordings_dir = Path(config.general.recordings_dir).expanduser()
    state_dir = Path(config.general.state_dir).expanduser()
    rec_err = _check_writable_dir(recordings_dir)
    state_err = _check_writable_dir(state_dir)
    if rec_err is not None or state_err is not None:
        checks.append(
            DoctorCheck(
                name="directories",
                status="fail",
                required=True,
                detail=f"Directory check failed (recordings_dir={recordings_dir}: {rec_err}; state_dir={state_dir}: {state_err})",
                hint="Verify filesystem permissions for recordings_dir and state_dir.",
            )
        )
    else:
        try:
            with JobQueue(state_dir / "queue.db") as queue:
                counts = queue.counts_by_status()
            checks.append(
                DoctorCheck(
                    name="directories",
                    status="ok",
                    required=True,
                    detail=f"recordings_dir={recordings_dir}, state_dir={state_dir}, queue.db ready (counts={counts})",
                )
            )
        except Exception as exc:
            checks.append(
                DoctorCheck(
                    name="directories",
                    status="fail",
                    required=True,
                    detail=f"Failed opening SQLite queue at {state_dir / 'queue.db'}: {exc}",
                    hint="Ensure state_dir supports SQLite WAL locking.",
                )
            )

    outbox_dir = Path(config.clip30.out_dir).expanduser()
    disk_targets: list[tuple[str, Path]] = [
        ("recordings_dir", recordings_dir),
        ("state_dir", state_dir),
    ]
    if sbc_mode or outbox_dir.exists():
        disk_targets.append(("clip30_out_dir", outbox_dir))
    checks.append(_check_disk_space(disk_targets))

    checks.append(_check_sbc_readiness(config, sbc_mode=sbc_mode))

    usb_target = usb_root_override if usb_root_override is not None else config.clip30.usb_root
    usb_required = (usb_root_override is not None) or (sbc_mode and bool((usb_target or "").strip()))
    checks.append(_check_usb_source(usb_target, required=usb_required))

    orphans = _count_orphan_temps([recordings_dir, state_dir, outbox_dir])
    if orphans:
        checks.append(
            DoctorCheck(
                name="orphan_temps",
                status="warn",
                required=False,
                detail=f"Found {len(orphans)} orphaned temp file(s) from prior interrupted write(s) (e.g. {orphans[0].name})",
                hint="Run 'tesla-livecam clip30 --once' or 'tesla-livecam retry' to prune power-loss temp files safely.",
            )
        )
    else:
        checks.append(
            DoctorCheck(
                name="orphan_temps",
                status="ok",
                required=False,
                detail="No orphaned power-loss .part/.tmp files detected",
            )
        )

    storage_check = _check_storage_backend(config)
    if sbc_mode:
        storage_check = DoctorCheck(
            name=storage_check.name,
            status=storage_check.status if storage_check.status != "fail" else "warn",
            required=False,
            detail=storage_check.detail,
            hint=storage_check.hint,
        )
    checks.append(storage_check)

    notify_bin = shutil.which("notify-send")
    if notify_bin:
        state = "enabled" if config.general.notify else "installed (disabled in config)"
        checks.append(
            DoctorCheck(
                name="notifications",
                status="ok",
                required=False,
                detail=f"notify-send available ({notify_bin}, {state})",
            )
        )
    else:
        checks.append(
            DoctorCheck(
                name="notifications",
                status="warn",
                required=False,
                detail="notify-send not found on PATH",
                hint="Install libnotify for desktop toast notifications.",
            )
        )

    return checks


def doctor_passed(checks: list[DoctorCheck]) -> bool:
    """Return True iff no required check has status == 'fail'."""
    return not any(check.required and check.status == "fail" for check in checks)


def evaluate_prerequisites(config: AppConfig) -> list[str]:
    """Return human-readable actionable strings for uncompleted manual setup prerequisites."""
    issues: list[str] = []
    if config.capture.adapter == "fixture":
        issues.append(
            "Capture adapter is still 'fixture' (synthetic demo mode). "
            "Configure [capture].adapter = 'adb' (or 'stream'/'command') for 2026 Model Y Live-Cam capture."
        )

    for check in run_doctor(config):
        if check.name in ("ffmpeg", "ffprobe", "capture_adapter", "storage_backend") and check.status in ("fail", "warn"):
            msg = f"{check.name}: {check.detail}"
            if check.hint:
                msg += f" — {check.hint}"
            issues.append(msg)
    return issues
