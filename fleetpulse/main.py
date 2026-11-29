"""Entry point for every FleetPulse Condense app.

One Docker image, three roles, chosen with the APP_ROLE env var:

  APP_ROLE=generator  Custom Input Connector: synthetic telemetry -> raw-telemetry
  APP_ROLE=enrich     Custom Transform 1:     raw-telemetry -> vehicle-state
  APP_ROLE=insights   Custom Transform 2:     vehicle-state -> fleet-events
  APP_ROLE=notify     Optional adapter:       critical-events -> webhook-out
                      (Discord/Slack body for the HTTPS output connector)

A tiny HTTP health endpoint runs on $PORT (default 8080) so the platform can
probe the container: GET / returns role and message counters.
"""

from __future__ import annotations

import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from . import config, kafka_io

log = logging.getLogger("fleetpulse")


def _start_health_server(role: str) -> None:
    port = config.env_int("PORT", "portNumber", "PORT_NUMBER", "HEALTH_PORT", default=8080)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            body = json.dumps({"app": "fleetpulse", "role": role, **kafka_io.STATS.as_dict()}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    try:
        server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    except OSError as exc:
        log.warning("health server not started on port %s: %s", port, exc)
        return
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info("health endpoint on :%s", port)


def main() -> None:
    logging.basicConfig(level=config.env("LOG_LEVEL", default="INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    role = (config.env("APP_ROLE", "ROLE", default="enrich") or "").lower()
    kafka_io.install_signal_handlers()
    _start_health_server(role)

    if role == "generator":
        from .generator import Simulator

        interval = config.env_float("EMIT_INTERVAL_S", default=1.0)
        sim = Simulator(seed=config.env_int("SIM_SEED", default=42),
                        speedup=config.env_float("SIM_SPEEDUP", default=1.0))
        kafka_io.run_source(lambda: sim.step(interval), config.output_topic("raw-telemetry"), interval)
    elif role == "enrich":
        from .enrich import Enricher

        kafka_io.run_transform(Enricher(), config.input_topic("raw-telemetry"),
                               config.output_topic("vehicle-state"),
                               config.env("KAFKA_GROUP_ID", "CONSUMER_GROUP", default=config.group("enrich")))
    elif role == "insights":
        from .insights import Insights

        kafka_io.run_transform(Insights(), config.input_topic("vehicle-state"),
                               config.output_topic("fleet-events"),
                               config.env("KAFKA_GROUP_ID", "CONSUMER_GROUP", default=config.group("insights")))
    elif role == "notify":
        from .notify import WebhookFormatter

        kafka_io.run_transform(WebhookFormatter(), config.input_topic("critical-events"),
                               config.output_topic("webhook-out"),
                               config.env("KAFKA_GROUP_ID", "CONSUMER_GROUP", default=config.group("notify")))
    else:
        raise SystemExit(f"Unknown APP_ROLE '{role}'. Use generator, enrich, insights or notify.")


if __name__ == "__main__":
    main()
