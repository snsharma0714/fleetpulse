"""Optional adapter: reshape critical events into a chat-webhook body.

Input  : <prefix>.critical-events   (from the Split utility)
Output : <prefix>.webhook-out       (read by the HTTPS output connector)

Condense's HTTPS output connector posts messages as they are; it does not
reshape them. Discord expects {"content": "..."} and Slack expects
{"text": "..."}, so this tiny transform produces exactly that.

WEBHOOK_STYLE = discord (default) | slack | generic (pass the event through)
"""

from __future__ import annotations

import json

from . import config

DISCORD_LIMIT = 1900  # Discord rejects content over 2000 characters


class WebhookFormatter:
    def __init__(self, style: str | None = None) -> None:
        self.style = (style or config.env("WEBHOOK_STYLE", default="discord") or "discord").lower()

    def process(self, msg: dict, now_ms: int) -> list[dict]:
        if msg.get("type") != "event":
            return []
        text = msg.get("content") or msg.get("message") or json.dumps(msg, separators=(",", ":"))
        if self.style == "discord":
            return [{"content": text[:DISCORD_LIMIT], "username": "FleetPulse"}]
        if self.style == "slack":
            return [{"text": text}]
        return [msg]

    def tick(self, now_ms: int) -> list[dict]:
        return []
