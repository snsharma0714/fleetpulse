"""Run generator -> enrich -> insights in one process, without Kafka.

For development and tests only. It exercises exactly the same processing code
that runs inside Condense, but the hand-off between stages is a function call
instead of a Kafka topic. The real project runs on Condense.
"""

from __future__ import annotations

from typing import Callable

from .enrich import Enricher
from .generator import Simulator
from .insights import Insights


class LocalPipeline:
    def __init__(self, seed: int = 42, speedup: float = 1.0, start_s: float | None = None,
                 builtin_alerts: bool = False) -> None:
        self.sim = Simulator(seed=seed, speedup=speedup, start_s=start_s)
        self.enrich = Enricher()
        # In Condense, overspeed / long-idle duration alerts come from the
        # prebuilt Alert utility; locally we emulate them in Insights.
        self.insights = Insights(builtin_duration_alerts=builtin_alerts)
        self.raw_count = 0

    def step(self, interval_s: float, now_ms: int, sink: Callable[[str, dict], None]) -> None:
        """Advance the simulation; sink(topic_kind, message) receives every output."""
        for raw in self.sim.step(interval_s):
            self.raw_count += 1
            for state in self.enrich.process(raw, now_ms):
                sink("vehicle-state", state)
                for out in self.insights.process(state, now_ms):
                    sink("fleet-events", out)
        for out in self.insights.tick(now_ms):
            sink("fleet-events", out)
