"""Domain exceptions for tesla-livecam."""


class TeslaLivecamError(Exception):
    """Base exception for all tesla-livecam errors."""


class ConfigError(TeslaLivecamError):
    """Invalid configuration file, environment override, or CLI option."""


class AdapterUnavailableError(TeslaLivecamError):
    """Missing external binary, unavailable device, or missing fixture path."""


class CaptureError(TeslaLivecamError):
    """Capture subprocess failure, timeout, or missing capture output."""


class MediaValidationError(TeslaLivecamError):
    """Media validation error (ffprobe failure, empty file, missing video stream, zero duration/frames)."""


class QueueError(TeslaLivecamError):
    """SQLite queue persistence or state transition error."""


class UploadError(TeslaLivecamError):
    """Storage backend failure, timeout, HTTP error, or verification mismatch."""
