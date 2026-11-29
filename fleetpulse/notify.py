"""Optional adapter: reshape critical events into a chat-webhook body.

Input  : <prefix>.critical-events   (from the Split utility)
         or <prefix>.fleet-events directly (the severity filter below does
         the routing then, if the Split utility isn't used)
Output : <prefix>.webhook-out       (read by the HTTPS output connector)

Condense's HTTPS output connector posts messages as they are; it does not
reshape them. Discord expects {"content": "..."} and Slack expects
{"text": "..."}, so this tiny transform produces exactly that.

WEBHOOK_STYLE      = discord (default) | slack | generic (pass the event through)
NOTIFY_SEVERITIES  = comma list of severities to forward (default "critical");
                     "all" forwards every event.

The Split utility may pass the event through unchanged, or wrapped
({"value": {...}}, {"data": {...}}), or as the custom JSON configured in the
utility. All of these are accepted.
"""

from __future__ import annotations

import json

from . import config

DISCORD_LIMIT = 1900  # Discord rejects content over 2000 characters
_WRAPPERS = ("value", "data", "payload", "record", "event", "body")


def _unwrap(msg):
    """Peel off up to three wrapper layers that platforms add around a record."""
    for _ in range(3):
        if not isinstance(msg, dict) or msg.get("type") == "event":
            break
        for key in _WRAPPERS:
            inner = msg.get(key)
            if isinstance(inner, str) and inner.lstrip().startswith("{"):
                try:
                    inner = json.loads(inner)
                except ValueError:
                    pass
            if isinstance(inner, dict):
                msg = inner
                break
        else:
            break
    return msg


class WebhookFormatter:
    def __init__(self, style: str | None = None, severities: str | None = None) -> None:
        self.style = (style or config.env("WEBHOOK_STYLE", default="discord") or "discord").lower()
        sev = (severities or config.env("NOTIFY_SEVERITIES", default="critical") or "critical").lower()
        self.severities = None if sev in ("all", "*") else {s.strip() for s in sev.split(",") if s.strip()}

    def _text(self, msg: dict) -> str | None:
        if msg.get("type") == "event":
            if self.severities is not None and str(msg.get("severity", "")).lower() not in self.severities:
                return None
            return msg.get("content") or msg.get("message") or json.dumps(msg, separators=(",", ":"))
        # Not one of our events: forward only if it already carries readable text
        # (e.g. a custom JSON configured in the Split utility).
        for key in ("content", "text", "message"):
            if isinstance(msg.get(key), str) and msg[key].strip():
                return msg[key]
        return None

    def process(self, msg: dict, now_ms: int) -> list[dict]:
        msg = _unwrap(msg)
        if not isinstance(msg, dict):
            return []
        text = self._text(msg)
        if text is None:
            return []
        if self.style == "discord":
            return [{"content": text[:DISCORD_LIMIT], "username": "FleetPulse"}]
        if self.style == "slack":
            return [{"text": text}]
        return [msg]

    def tick(self, now_ms: int) -> list[dict]:
        return []
