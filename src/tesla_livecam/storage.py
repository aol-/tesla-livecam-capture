"""Pluggable storage backends for tesla-livecam."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import shutil
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Protocol

from tesla_livecam.config import AppConfig
from tesla_livecam.errors import ConfigError, UploadError
from tesla_livecam.media import compute_sha256
from tesla_livecam.models import JobRecord, UploadResult, utc_now_iso, validate_event_id

logger = logging.getLogger(__name__)

VALID_STORAGE_BACKENDS = ("local_dir", "gdrive", "http", "command")
_CHUNK_SIZE = 1024 * 1024


class StorageBackend(Protocol):
    """Protocol implemented by all storage upload backends."""

    name: str

    def upload(self, job: JobRecord) -> UploadResult:
        """Upload a captured recording (and optional sidecar) for the given job."""
        ...


def _resolve_binary(bin_spec: str, install_hint: str) -> str:
    spec = bin_spec.strip()
    if not spec:
        raise UploadError(f"Storage binary path is empty. {install_hint}")
    if os.path.sep in spec or (os.path.altsep and os.path.altsep in spec):
        candidate = Path(spec).expanduser()
        if candidate.is_file() and os.access(candidate, os.X_OK):
            return str(candidate)
        raise UploadError(f"Executable not found or not executable: {candidate}. {install_hint}")
    resolved = shutil.which(spec)
    if not resolved:
        raise UploadError(f"Executable {spec!r} not found on PATH. {install_hint}")
    return resolved


def _atomic_copy_verified(
    src_path: Path,
    dest_dir: Path,
    dest_filename: str,
    expected_size: int | None = None,
    expected_sha256: str | None = None,
) -> tuple[Path, int, str]:
    """Copy src_path to dest_dir/dest_filename atomically with fsync and SHA-256 verification."""
    dest_file = dest_dir / dest_filename
    part_file = dest_dir / f"{dest_filename}.part.{os.getpid()}.tmp"
    hasher = hashlib.sha256()
    written_bytes = 0

    try:
        with src_path.open("rb") as src_fh, part_file.open("wb") as dst_fh:
            while True:
                chunk = src_fh.read(_CHUNK_SIZE)
                if not chunk:
                    break
                dst_fh.write(chunk)
                hasher.update(chunk)
                written_bytes += len(chunk)
            dst_fh.flush()
            os.fsync(dst_fh.fileno())

        written_sha256 = hasher.hexdigest()
        actual_size = part_file.stat().st_size
        if actual_size != written_bytes:
            raise UploadError(
                f"Destination size mismatch for {part_file}: expected {written_bytes} bytes, got {actual_size}"
            )
        if expected_size is not None and actual_size != expected_size:
            raise UploadError(
                f"Uploaded size mismatch for {dest_filename}: expected {expected_size} bytes, got {actual_size}"
            )

        disk_sha256 = compute_sha256(part_file)
        if disk_sha256 != written_sha256:
            raise UploadError(
                f"Destination read-back SHA-256 mismatch for {dest_filename}: {disk_sha256} != {written_sha256}"
            )
        if expected_sha256 is not None and disk_sha256 != expected_sha256:
            raise UploadError(
                f"Uploaded SHA-256 mismatch for {dest_filename}: expected {expected_sha256}, got {disk_sha256}"
            )

        os.replace(part_file, dest_file)
        return dest_file, actual_size, disk_sha256
    except UploadError:
        raise
    except OSError as exc:
        raise UploadError(f"Failed atomic copy to {dest_file}: {exc}") from exc
    finally:
        if part_file.exists():
            try:
                part_file.unlink()
            except OSError:
                pass


class LocalDirStorageBackend:
    """Atomically copies recordings and sidecars into a local or mounted directory."""

    name = "local_dir"

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.dest_dir = Path(config.storage.local_dir.dest_dir).expanduser()
        self.upload_sidecar = config.storage.upload_sidecar

    def upload(self, job: JobRecord) -> UploadResult:
        src_path = Path(job.local_path)
        if not src_path.is_file():
            raise UploadError(f"Local recording file does not exist: {src_path}")

        src_size = src_path.stat().st_size
        if src_size != job.size_bytes:
            raise UploadError(
                f"Local recording size mismatch for {src_path}: expected {job.size_bytes}, got {src_size}"
            )
        src_sha256 = compute_sha256(src_path)
        if src_sha256 != job.sha256:
            raise UploadError(
                f"Local recording SHA-256 mismatch for {src_path}: expected {job.sha256}, got {src_sha256}"
            )

        target_dir = (
            self.dest_dir / validate_event_id(job.event_id)
            if job.event_id
            else self.dest_dir
        )

        try:
            target_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise UploadError(f"Cannot create destination directory {target_dir}: {exc}") from exc

        dest_file, bytes_uploaded, _ = _atomic_copy_verified(
            src_path=src_path,
            dest_dir=target_dir,
            dest_filename=job.filename,
            expected_size=job.size_bytes,
            expected_sha256=job.sha256,
        )

        if job.event_id:
            for extra_name in ("event.json", f"{job.event_id}.fcpxml"):
                extra_src = src_path.parent / extra_name
                if extra_src.is_file():
                    try:
                        extra_size = extra_src.stat().st_size
                        extra_sha = compute_sha256(extra_src)
                        _atomic_copy_verified(
                            src_path=extra_src,
                            dest_dir=target_dir,
                            dest_filename=extra_name,
                            expected_size=extra_size,
                            expected_sha256=extra_sha,
                        )
                    except Exception as exc:
                        logger.warning(
                            "Best-effort copy of %s to %s failed: %s",
                            extra_name,
                            target_dir,
                            exc,
                        )

        sidecar_remote_uri: str | None = None
        if self.upload_sidecar and job.sidecar_path:
            sidecar_src = Path(job.sidecar_path)
            if sidecar_src.is_file():
                sidecar_size = sidecar_src.stat().st_size
                sidecar_sha = compute_sha256(sidecar_src)
                dest_sidecar, _, _ = _atomic_copy_verified(
                    src_path=sidecar_src,
                    dest_dir=target_dir,
                    dest_filename=sidecar_src.name,
                    expected_size=sidecar_size,
                    expected_sha256=sidecar_sha,
                )
                sidecar_remote_uri = str(dest_sidecar)

        fcpxml_remote_uri: str | None = None
        if self.upload_sidecar and job.fcpxml_path:
            fcpxml_src = Path(job.fcpxml_path)
            if fcpxml_src.is_file():
                fcpxml_size = fcpxml_src.stat().st_size
                fcpxml_sha = compute_sha256(fcpxml_src)
                dest_fcpxml, _, _ = _atomic_copy_verified(
                    src_path=fcpxml_src,
                    dest_dir=target_dir,
                    dest_filename=fcpxml_src.name,
                    expected_size=fcpxml_size,
                    expected_sha256=fcpxml_sha,
                )
                fcpxml_remote_uri = str(dest_fcpxml)

        return UploadResult(
            backend=self.name,
            remote_id=None,
            remote_uri=str(dest_file),
            uploaded_at=utc_now_iso(),
            bytes_uploaded=bytes_uploaded,
            sidecar_remote_uri=sidecar_remote_uri,
            fcpxml_remote_uri=fcpxml_remote_uri,
        )


class GDriveStorageBackend:
    """Uploads recordings to Google Drive via the gdrive CLI."""

    name = "gdrive"

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.gdrive_bin = config.storage.gdrive.gdrive_bin
        self.folder_id = config.storage.gdrive.folder_id.strip()
        self.timeout_seconds = config.storage.gdrive.timeout_seconds
        self.upload_sidecar = config.storage.upload_sidecar

    def _run_gdrive_upload(self, gdrive_exe: str, file_path: Path) -> str:
        cmd = [gdrive_exe, "mutate", "upload"]
        if self.folder_id:
            cmd.extend(["--parent", self.folder_id])
        cmd.extend(["--json", str(file_path)])

        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self.timeout_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise UploadError(
                f"gdrive upload timed out after {self.timeout_seconds}s for {file_path.name}"
            ) from exc
        except OSError as exc:
            raise UploadError(f"Failed to execute gdrive CLI ({gdrive_exe}): {exc}") from exc

        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
            raise UploadError(
                f"gdrive upload failed (exit {proc.returncode}): {detail}. "
                "Verify authentication with 'gdrive auth status' or 'gdrive auth login'."
            )

        stdout = proc.stdout.strip()
        try:
            payload = json.loads(stdout)
        except json.JSONDecodeError as exc:
            raise UploadError(
                f"gdrive upload returned invalid JSON: {stdout[:300]!r}"
            ) from exc

        if not isinstance(payload, dict):
            raise UploadError(f"gdrive upload returned unexpected JSON payload: {payload!r}")

        remote_id = payload.get("id")
        if not isinstance(remote_id, str) or not remote_id.strip():
            raise UploadError(
                f"gdrive upload JSON response missing non-empty 'id': {payload!r}"
            )
        return remote_id.strip()

    def upload(self, job: JobRecord) -> UploadResult:
        src_path = Path(job.local_path)
        if not src_path.is_file():
            raise UploadError(f"Local recording file does not exist: {src_path}")

        gdrive_exe = _resolve_binary(
            self.gdrive_bin,
            "Install the gdrive CLI and run 'gdrive auth login'.",
        )
        remote_id = self._run_gdrive_upload(gdrive_exe, src_path)
        remote_uri = f"gdrive://{remote_id}"

        sidecar_remote_uri: str | None = None
        if self.upload_sidecar and job.sidecar_path:
            sidecar_src = Path(job.sidecar_path)
            if sidecar_src.is_file():
                try:
                    sidecar_id = self._run_gdrive_upload(gdrive_exe, sidecar_src)
                    sidecar_remote_uri = f"gdrive://{sidecar_id}"
                except Exception as exc:
                    logger.warning(
                        "Best-effort sidecar upload to gdrive failed for %s: %s",
                        sidecar_src.name,
                        exc,
                    )

        fcpxml_remote_uri: str | None = None
        if self.upload_sidecar and job.fcpxml_path:
            fcpxml_src = Path(job.fcpxml_path)
            if fcpxml_src.is_file():
                try:
                    fcpxml_id = self._run_gdrive_upload(gdrive_exe, fcpxml_src)
                    fcpxml_remote_uri = f"gdrive://{fcpxml_id}"
                except Exception as exc:
                    logger.warning(
                        "Best-effort FCPXML upload to gdrive failed for %s: %s",
                        fcpxml_src.name,
                        exc,
                    )

        return UploadResult(
            backend=self.name,
            remote_id=remote_id,
            remote_uri=remote_uri,
            uploaded_at=utc_now_iso(),
            bytes_uploaded=src_path.stat().st_size,
            sidecar_remote_uri=sidecar_remote_uri,
            fcpxml_remote_uri=fcpxml_remote_uri,
        )


def _build_http_target_url(
    template_url: str,
    filename: str,
    event_id: str | None = None,
) -> str:
    encoded_name = urllib.parse.quote(filename, safe="")
    resolved = template_url
    if "{event_id}" in resolved:
        encoded_ev = urllib.parse.quote(event_id or "single", safe="")
        resolved = resolved.replace("{event_id}", encoded_ev)
    if "{filename}" in resolved:
        return resolved.replace("{filename}", encoded_name)
    parsed = urllib.parse.urlsplit(resolved)
    base_path = parsed.path.rstrip("/")
    if event_id:
        encoded_ev = urllib.parse.quote(event_id, safe="")
        new_path = f"{base_path}/{encoded_ev}/{encoded_name}"
    else:
        new_path = f"{base_path}/{encoded_name}"
    return urllib.parse.urlunsplit(
        (parsed.scheme, parsed.netloc, new_path, parsed.query, parsed.fragment)
    )


class HttpStorageBackend:
    """Streams recordings via HTTP PUT/POST using stdlib urllib.request."""

    name = "http"

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.url = config.storage.http.url.strip()
        self.method = config.storage.http.method.upper()
        self.headers = dict(config.storage.http.headers)
        self.bearer_token = (
            config.storage.http.bearer_token or os.environ.get("TESLA_LIVECAM_HTTP_TOKEN", "")
        ).strip()
        self.timeout_seconds = config.storage.http.timeout_seconds
        self.expected_statuses = tuple(config.storage.http.expected_statuses)
        self.upload_sidecar = config.storage.upload_sidecar

    def _validate_url(self) -> None:
        if not self.url:
            raise ConfigError("storage.http.url must not be empty when using the 'http' backend")
        parsed = urllib.parse.urlsplit(self.url)
        if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
            raise ConfigError(
                f"storage.http.url must be a valid http:// or https:// URL, got: {self.url!r}"
            )

    def _upload_file(self, target_url: str, file_path: Path, default_content_type: str) -> int:
        file_size = file_path.stat().st_size
        req_headers: dict[str, str] = {}
        lower_keys: set[str] = set()
        for key, value in self.headers.items():
            req_headers[str(key)] = str(value)
            lower_keys.add(str(key).lower())

        req_headers["Content-Length"] = str(file_size)
        if "content-type" not in lower_keys:
            req_headers["Content-Type"] = default_content_type
        if self.bearer_token and "authorization" not in lower_keys:
            req_headers["Authorization"] = f"Bearer {self.bearer_token}"

        try:
            with file_path.open("rb") as fh:
                req = urllib.request.Request(
                    target_url,
                    data=fh,
                    headers=req_headers,
                    method=self.method,
                )
                with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                    status = int(resp.status)
                    resp.read(4096)
        except urllib.error.HTTPError as exc:
            try:
                if exc.code in self.expected_statuses:
                    return file_size
                body_preview = ""
                try:
                    body_preview = exc.read(512).decode("utf-8", errors="replace").strip()
                except Exception:
                    pass
                detail = f" ({body_preview})" if body_preview else ""
                raise UploadError(
                    f"HTTP upload to {target_url} failed with status {exc.code}{detail}"
                ) from exc
            finally:
                exc.close()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise UploadError(f"HTTP upload to {target_url} failed: {exc}") from exc

        if status not in self.expected_statuses:
            raise UploadError(
                f"HTTP upload to {target_url} returned unexpected status {status} "
                f"(expected one of {list(self.expected_statuses)})"
            )
        return file_size

    def upload(self, job: JobRecord) -> UploadResult:
        self._validate_url()

        src_path = Path(job.local_path)
        if not src_path.is_file():
            raise UploadError(f"Local recording file does not exist: {src_path}")

        target_url = _build_http_target_url(self.url, job.filename, event_id=job.event_id)
        bytes_uploaded = self._upload_file(target_url, src_path, "video/mp4")

        sidecar_remote_uri: str | None = None
        if self.upload_sidecar and job.sidecar_path:
            sidecar_src = Path(job.sidecar_path)
            if sidecar_src.is_file():
                sidecar_url = _build_http_target_url(
                    self.url, sidecar_src.name, event_id=job.event_id
                )
                try:
                    self._upload_file(sidecar_url, sidecar_src, "application/json")
                    sidecar_remote_uri = sidecar_url
                except Exception as exc:
                    logger.warning(
                        "Best-effort sidecar upload to %s failed: %s",
                        sidecar_url,
                        exc,
                    )

        fcpxml_remote_uri: str | None = None
        if self.upload_sidecar and job.fcpxml_path:
            fcpxml_src = Path(job.fcpxml_path)
            if fcpxml_src.is_file():
                fcpxml_url = _build_http_target_url(
                    self.url, fcpxml_src.name, event_id=job.event_id
                )
                try:
                    self._upload_file(fcpxml_url, fcpxml_src, "application/xml; charset=utf-8")
                    fcpxml_remote_uri = fcpxml_url
                except Exception as exc:
                    logger.warning(
                        "Best-effort FCPXML upload to %s failed: %s",
                        fcpxml_url,
                        exc,
                    )

        return UploadResult(
            backend=self.name,
            remote_id=None,
            remote_uri=target_url,
            uploaded_at=utc_now_iso(),
            bytes_uploaded=bytes_uploaded,
            sidecar_remote_uri=sidecar_remote_uri,
            fcpxml_remote_uri=fcpxml_remote_uri,
        )


class CommandStorageBackend:
    """Uploads recordings by executing a user-configured command argv template."""

    name = "command"

    def __init__(self, config: AppConfig) -> None:
        self.config = config
        self.argv = list(config.storage.command.argv)
        self.timeout_seconds = config.storage.command.timeout_seconds

    def upload(self, job: JobRecord) -> UploadResult:
        if not self.argv:
            raise ConfigError("storage.command.argv must not be empty when using the 'command' backend")

        src_path = Path(job.local_path)
        if not src_path.is_file():
            raise UploadError(f"Local recording file does not exist: {src_path}")

        context = {
            "file_path": job.local_path,
            "filename": job.filename,
            "sidecar_path": job.sidecar_path,
            "fcpxml_path": job.fcpxml_path or "",
            "camera": job.camera,
            "event_id": job.event_id or "",
            "sha256": job.sha256,
            "vehicle": job.vehicle,
        }

        placeholder_re = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}|\{\}")

        def _replace_placeholder(match: re.Match[str]) -> str:
            key = match.group(1)
            if not key or key not in context:
                raise ConfigError(
                    f"Invalid placeholder in storage.command.argv token {token!r}: {match.group(0)!r}"
                )
            return str(context[key])

        formatted_argv: list[str] = []
        for token in self.argv:
            formatted_argv.append(placeholder_re.sub(_replace_placeholder, str(token)))

        try:
            proc = subprocess.run(
                formatted_argv,
                capture_output=True,
                text=True,
                shell=False,
                timeout=self.timeout_seconds,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise UploadError(
                f"Upload command timed out after {self.timeout_seconds}s: {formatted_argv[0]}"
            ) from exc
        except FileNotFoundError as exc:
            raise UploadError(
                f"Upload command binary not found: {formatted_argv[0]}"
            ) from exc
        except OSError as exc:
            raise UploadError(f"Failed to run upload command {formatted_argv[0]}: {exc}") from exc

        if proc.returncode != 0:
            detail = proc.stderr.strip() or proc.stdout.strip() or f"exit code {proc.returncode}"
            raise UploadError(
                f"Upload command {formatted_argv[0]!r} failed (exit {proc.returncode}): {detail}"
            )

        return UploadResult(
            backend=self.name,
            remote_id=None,
            remote_uri=f"command://{formatted_argv[0]}",
            uploaded_at=utc_now_iso(),
            bytes_uploaded=src_path.stat().st_size,
            sidecar_remote_uri=None,
        )


def get_storage_backend(
    config: AppConfig,
    backend_override: str | None = None,
) -> StorageBackend:
    """Return the configured StorageBackend instance."""
    backend_name = (backend_override or config.storage.backend).strip()
    if backend_name == "local_dir":
        return LocalDirStorageBackend(config)
    if backend_name == "gdrive":
        return GDriveStorageBackend(config)
    if backend_name == "http":
        return HttpStorageBackend(config)
    if backend_name == "command":
        return CommandStorageBackend(config)
    raise ConfigError(
        f"Unknown storage backend {backend_name!r}; expected one of {VALID_STORAGE_BACKENDS}"
    )
