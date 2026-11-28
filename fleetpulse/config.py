"""Environment-variable configuration shared by every FleetPulse app.

Condense passes configuration to custom transforms as environment variables
set in the deploy UI. Because the exact names Condense injects can vary, each
setting accepts a few common aliases. Set TEAM_PREFIX once and topic names and
consumer groups are derived from it (the shared cluster only allows resources
that start with your team prefix).
"""

from __future__ import annotations

import json
import os
from pathlib import Path


def _load_dotenv(path: Path = Path(".env")) -> None:
    """Load KEY=VALUE lines from ./.env for local runs (never overrides real env)."""
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, val = line.partition("=")
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


_load_dotenv()


def env(*names: str, default: str | None = None) -> str | None:
    for name in names:
        val = os.environ.get(name)
        if val is not None and val.strip() != "":
            return val.strip()
    return default


def env_float(*names: str, default: float) -> float:
    val = env(*names)
    return float(val) if val is not None else default


def env_int(*names: str, default: int) -> int:
    val = env(*names)
    return int(float(val)) if val is not None else default


def env_bool(*names: str, default: bool) -> bool:
    val = env(*names)
    if val is None:
        return default
    return val.lower() in ("1", "true", "yes", "on", "y")


TEAM_PREFIX = env("TEAM_PREFIX", "KAFKA_TEAM_PREFIX", default="fleetpulse")


def topic(kind: str) -> str:
    """Default topic name for a pipeline stage, e.g. topic('raw-telemetry')."""
    return f"{TEAM_PREFIX}.{kind}"


def group(name: str) -> str:
    return f"{TEAM_PREFIX}.cg-{name}"


# ---------------------------------------------------------------- Kafka -----
def kafka_conf() -> dict:
    """librdkafka client settings built from env vars."""
    bootstrap = env(
        "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_BOOTSTRAP_SERVER", "KAFKA_BROKERS",
        "BOOTSTRAP_SERVERS", "KAFKA_BROKER", "KAFKA_URL",
    )
    if not bootstrap:
        raise RuntimeError(
            "Kafka bootstrap servers not set. Set KAFKA_BOOTSTRAP_SERVERS "
            "(host:port of the Condense-managed Kafka cluster)."
        )
    conf: dict = {
        "bootstrap.servers": bootstrap,
        "client.id": env("KAFKA_CLIENT_ID", default=f"{TEAM_PREFIX}-fleetpulse"),
        # Resilience on a shared cluster: back off and keep retrying.
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10_000,
        "socket.keepalive.enable": True,
    }
    username = env("KAFKA_SASL_USERNAME", "KAFKA_USERNAME", "SASL_USERNAME", "KAFKA_USER")
    password = env("KAFKA_SASL_PASSWORD", "KAFKA_PASSWORD", "SASL_PASSWORD")
    protocol = env("KAFKA_SECURITY_PROTOCOL", "SECURITY_PROTOCOL")
    if username:
        # Condense-managed Kafka supports SCRAM-SHA-512 (not PLAIN) for SASL.
        conf["sasl.mechanism"] = env("KAFKA_SASL_MECHANISM", "SASL_MECHANISM", default="SCRAM-SHA-512")
        conf["sasl.username"] = username
        conf["sasl.password"] = password or ""
        conf["security.protocol"] = protocol or "SASL_SSL"
    elif protocol:
        conf["security.protocol"] = protocol
    ca = env("KAFKA_SSL_CA_LOCATION", "SSL_CA_LOCATION")
    if ca:
        conf["ssl.ca.location"] = ca
    # Anything else: KAFKA_EXTRA_CONFIG='{"ssl.endpoint.identification.algorithm":"none"}'
    extra = env("KAFKA_EXTRA_CONFIG")
    if extra:
        conf.update(json.loads(extra))
    return conf


def redacted(conf: dict) -> dict:
    return {k: ("***" if "password" in k or "secret" in k else v) for k, v in conf.items()}


def input_topic(default_kind: str) -> str:
    return env("INPUT_TOPIC", "KAFKA_INPUT_TOPIC", "INPUT_TOPICS", "SOURCE_TOPIC", default=topic(default_kind))


def output_topic(default_kind: str) -> str:
    return env("OUTPUT_TOPIC", "KAFKA_OUTPUT_TOPIC", "OUTPUT_TOPICS", "SINK_TOPIC", default=topic(default_kind))


# ------------------------------------------------------ business settings ---
SPEED_LIMIT_KMPH = env_float("SPEED_LIMIT_KMPH", default=60.0)
IDLE_FUEL_LPH = env_float("IDLE_FUEL_LPH", default=1.8)  # litres/hour burned while idling
DIESEL_PRICE_INR = env_float("DIESEL_PRICE_INR", default=90.0)
