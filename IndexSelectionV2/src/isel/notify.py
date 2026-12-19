"""Messages to a Discord webhook when a service ends a golden day badly.

The services keep their own records, and a final record never acts again: without a
message nobody looks before the list is measured. A message is sent once, after the
record is saved, and a webhook that fails never reaches the service.

Messages hold only names, dates, states and exception classes. An exception's text can
hold a DSN, so it stays in the service's log. This module must not load DuckDB: the
refresh parent imports it and idles for days.
"""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.request
from datetime import date

from isel.config import Config

log = logging.getLogger(__name__)

# Discord's proxy refuses urllib's default agent with a 403.
USER_AGENT = "isel-notify/1"


def send(cfg: Config, text: str) -> bool:
    """Posts `text`; returns whether the webhook took it. Never raises."""
    from isel.pg import require_env

    try:
        url = require_env(cfg.notify.webhook_env)
    except (RuntimeError, OSError) as exc:
        log.warning("alert not sent, no webhook (%s): %s", type(exc).__name__, text)
        return False
    body = {"content": text, "allowed_mentions": {"parse": []}}
    try:
        request = urllib.request.Request(
            url, json.dumps(body).encode(), method="POST",
            headers={"Content-Type": "application/json", "User-Agent": USER_AGENT})
        with urllib.request.urlopen(request, timeout=cfg.notify.timeout_s):
            return True
    except Exception as exc:
        # Only the class and the HTTP code: the message can hold the URL, a secret.
        code = f" {exc.code}" if isinstance(exc, urllib.error.HTTPError) else ""
        log.error("alert not sent (%s%s): %s", type(exc).__name__, code, text)
        return False


def alert(cfg: Config, service: str, golden_day: date, status: str,
          **facts: str | None) -> bool:
    """Says that `service` ended `golden_day` as `status`, with `facts` as `name: value`.

    Pass no exception text in `facts`.
    """
    detail = ", ".join(f"{name}: {value or 'none'}" for name, value in facts.items())
    return send(cfg, f"isel {service}: golden day {golden_day} ended {status}"
                     + (f" ({detail})" if detail else ""))


def warn(cfg: Config, service: str, golden_day: date, what: str) -> bool:
    """Says that `service` still waits on `golden_day` for `what`; pass no exception text."""
    return send(cfg, f"isel {service}: golden day {golden_day} still waits: {what}")
