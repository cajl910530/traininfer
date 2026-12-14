#!/usr/bin/env python3
"""Time helpers shared by console modules.

``datetime.utcnow()`` is deprecated since Python 3.12 and scheduled for removal.
Several modules store naive-UTC timestamps with a trailing ``Z``
(``datetime.utcnow().isoformat() + "Z"``), so switching to
``datetime.now(timezone.utc)`` directly would change the stored format.

:func:`utc_now` keeps the exact previous behaviour (naive UTC) without the
deprecated call, so existing rows and tests stay compatible.
"""

from __future__ import annotations

from datetime import datetime, timezone


def utc_now() -> datetime:
    """Return the current UTC time as a naive ``datetime`` (no tzinfo)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def utc_now_iso() -> str:
    """Return ``utc_now().isoformat() + "Z"`` — the format used across the DB."""
    return utc_now().isoformat() + "Z"
