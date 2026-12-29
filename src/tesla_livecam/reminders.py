"""Once-daily manual setup prerequisite reminders and cleared confirmation."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal

from tesla_livecam.config import AppConfig
from tesla_livecam.doctor import evaluate_prerequisites
from tesla_livecam.models import format_iso_utc, parse_iso_utc
from tesla_livecam.notify import dispatch_alert
from tesla_livecam.queue import flock_guard


@dataclass(slots=True)
class ReminderOutcome:
    """Outcome of evaluating manual setup prerequisites and dispatching alerts."""

    state: Literal["pending", "ready"]
    action: Literal[
        "reminded",
        "throttled",
        "cleared_confirmed",
        "ready_noop",
        "suppressed_disabled",
    ]
    pending_items: list[str]
    notified: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize outcome to a plain JSON-friendly dictionary."""
        return asdict(self)


def _coerce_utc(now: datetime | None) -> datetime:
    if now is None:
        return datetime.now(timezone.utc)
    if now.tzinfo is None:
        return now.replace(tzinfo=timezone.utc)
    return now.astimezone(timezone.utc)


def _default_state() -> dict[str, Any]:
    return {
        "state": "ready",
        "pending_items": [],
        "last_reminded_at": None,
        "cleared_notified_at": None,
    }


def _load_state(state_path: Path) -> tuple[dict[str, Any], bool]:
    if not state_path.is_file():
        return _default_state(), False
    try:
        raw = json.loads(state_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return _default_state(), False
    if not isinstance(raw, dict):
        return _default_state(), False

    prev_state = "pending" if raw.get("state") == "pending" else "ready"
    raw_items = raw.get("pending_items")
    pending_items = [str(item) for item in raw_items] if isinstance(raw_items, list) else []
    last_reminded = raw.get("last_reminded_at")
    last_reminded_at = last_reminded if isinstance(last_reminded, str) else None
    cleared_notified = raw.get("cleared_notified_at")
    cleared_notified_at = cleared_notified if isinstance(cleared_notified, str) else None

    return {
        "state": prev_state,
        "pending_items": pending_items,
        "last_reminded_at": last_reminded_at,
        "cleared_notified_at": cleared_notified_at,
    }, True


def _write_state_atomic(state_path: Path, payload: dict[str, Any]) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = state_path.with_name(f"{state_path.name}.{os.getpid()}.tmp")
    encoded = json.dumps(payload, indent=2) + "\n"
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(encoded)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, state_path)
    finally:
        tmp_path.unlink(missing_ok=True)


def check_and_notify_prerequisites(
    config: AppConfig,
    now: datetime | None = None,
    evaluator: Callable[[AppConfig], list[str]] | None = None,
) -> ReminderOutcome:
    """Check manual setup prerequisites and emit at most one reminder per 24 hours.

    Suppresses reminders automatically once prerequisites become ready and emits
    a one-time confirmation alert on transition from 'pending' to 'ready'.
    """
    state_dir = Path(config.general.state_dir).expanduser()
    state_path = state_dir / "prereq_reminders.json"
    lock_path = state_dir / "reminders.lock"
    now_utc = _coerce_utc(now)
    now_iso = format_iso_utc(now_utc)

    with flock_guard(lock_path):
        prev_data, loaded_ok = _load_state(state_path)
        prev_state = prev_data["state"]
        last_reminded_at: str | None = prev_data["last_reminded_at"]
        cleared_notified_at: str | None = prev_data["cleared_notified_at"]

        pending_items = list((evaluator or evaluate_prerequisites)(config))
        channels_active = bool(config.general.notify or config.general.webhook_url.strip())

        if pending_items:
            due = False
            if not last_reminded_at:
                due = True
            else:
                try:
                    last_dt = parse_iso_utc(last_reminded_at)
                    due = (now_utc - last_dt) >= timedelta(hours=24)
                except (ValueError, TypeError):
                    due = True

            if due and channels_active:
                body = "\n".join(f"- {item}" for item in pending_items)
                dispatch_alert(
                    config,
                    "Tesla Live-Cam Setup Required",
                    body,
                    urgency="normal",
                )
                new_payload = {
                    "state": "pending",
                    "pending_items": pending_items,
                    "last_reminded_at": now_iso,
                    "cleared_notified_at": None,
                }
                _write_state_atomic(state_path, new_payload)
                return ReminderOutcome(
                    state="pending",
                    action="reminded",
                    pending_items=pending_items,
                    notified=True,
                )

            if due and not channels_active:
                new_payload = {
                    "state": "pending",
                    "pending_items": pending_items,
                    "last_reminded_at": last_reminded_at,
                    "cleared_notified_at": cleared_notified_at,
                }
                _write_state_atomic(state_path, new_payload)
                return ReminderOutcome(
                    state="pending",
                    action="suppressed_disabled",
                    pending_items=pending_items,
                    notified=False,
                )

            new_payload = {
                "state": "pending",
                "pending_items": pending_items,
                "last_reminded_at": last_reminded_at,
                "cleared_notified_at": cleared_notified_at,
            }
            _write_state_atomic(state_path, new_payload)
            return ReminderOutcome(
                state="pending",
                action="throttled",
                pending_items=pending_items,
                notified=False,
            )

        # pending_items is empty -> prerequisites ready
        if prev_state == "pending":
            new_payload = {
                "state": "ready",
                "pending_items": [],
                "last_reminded_at": last_reminded_at,
                "cleared_notified_at": now_iso,
            }
            if channels_active:
                dispatch_alert(
                    config,
                    "Tesla Live-Cam Ready",
                    "All manual setup prerequisites are complete; reminders suppressed.",
                    urgency="normal",
                )
                _write_state_atomic(state_path, new_payload)
                return ReminderOutcome(
                    state="ready",
                    action="cleared_confirmed",
                    pending_items=[],
                    notified=True,
                )
            _write_state_atomic(state_path, new_payload)
            return ReminderOutcome(
                state="ready",
                action="ready_noop",
                pending_items=[],
                notified=False,
            )

        new_payload = {
            "state": "ready",
            "pending_items": [],
            "last_reminded_at": last_reminded_at,
            "cleared_notified_at": cleared_notified_at,
        }
        if not loaded_ok or prev_data != new_payload:
            _write_state_atomic(state_path, new_payload)
        return ReminderOutcome(
            state="ready",
            action="ready_noop",
            pending_items=[],
            notified=False,
        )
