"""Desktop notification helper using notify-send."""

from __future__ import annotations

import logging
import shutil
import subprocess
from typing import Literal

logger = logging.getLogger(__name__)


def send_notification(
    enabled: bool,
    title: str,
    body: str,
    urgency: Literal["low", "normal", "critical"] = "normal",
) -> bool:
    """Send a best-effort desktop notification via notify-send.

    Returns True if notify-send exited 0, False otherwise. Never raises.
    """
    if not enabled:
        return False

    notify_bin = shutil.which("notify-send")
    if not notify_bin:
        return False

    if urgency not in ("low", "normal", "critical"):
        urgency = "normal"

    try:
        proc = subprocess.run(
            [notify_bin, "-a", "tesla-livecam", "-u", urgency, title, body],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        if proc.returncode != 0:
            logger.debug(
                "notify-send exited with code %s: %s",
                proc.returncode,
                proc.stderr.strip(),
            )
            return False
        return True
    except Exception as exc:  # pragma: no cover - defensive best-effort guard
        logger.debug("notify-send failed: %s", exc)
        return False
