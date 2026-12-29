"""Desktop and webhook notification helpers for tesla-livecam."""

from __future__ import annotations

import json
import logging
import shutil
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from typing import TYPE_CHECKING, Literal

from tesla_livecam import __version__

if TYPE_CHECKING:
    from tesla_livecam.config import AppConfig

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


def send_webhook(
    webhook_url: str,
    title: str,
    body: str,
    urgency: Literal["low", "normal", "critical"] = "normal",
) -> bool:
    """Send a best-effort Discord/Slack-compatible JSON webhook alert.

    Returns True on HTTP 200..299, False otherwise. Never raises.
    """
    url = webhook_url.strip()
    if not url:
        return False

    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
        logger.debug("Skipping invalid webhook URL: %r", url)
        return False

    payload = {
        "content": f"**{title}**\n{body}",
        "text": f"*{title}*\n{body}",
        "username": "tesla-livecam",
    }
    encoded = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=encoded,
        headers={
            "Content-Type": "application/json",
            "User-Agent": f"tesla-livecam/{__version__}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            status = int(resp.status)
            resp.read(1024)
            return 200 <= status <= 299
    except urllib.error.HTTPError as exc:
        logger.debug("Webhook notification failed for %s: HTTP %s", url, exc.code)
        exc.close()
        return False
    except Exception as exc:
        logger.debug("Webhook notification failed for %s: %s", url, exc)
        return False


def dispatch_alert(
    config: AppConfig,
    title: str,
    body: str,
    urgency: Literal["low", "normal", "critical"] = "normal",
) -> dict[str, bool]:
    """Dispatch an alert to configured desktop and webhook channels."""
    return {
        "notify": send_notification(config.general.notify, title, body, urgency=urgency),
        "webhook": send_webhook(config.general.webhook_url, title, body, urgency=urgency),
    }
