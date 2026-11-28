"""Check that your Kafka settings work: connect and list the topics you can see.

    python scripts/kafka_check.py

Reads the same env vars / .env file as the apps. Prints no secrets.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from confluent_kafka.admin import AdminClient  # noqa: E402

from fleetpulse import config  # noqa: E402


def main() -> None:
    conf = config.kafka_conf()
    print("Connecting with:", config.redacted(conf))
    md = AdminClient(conf).list_topics(timeout=15)
    print(f"Connected. Brokers: {len(md.brokers)}")
    mine = sorted(t for t in md.topics if t.startswith(config.TEAM_PREFIX))
    print(f"Topics with prefix '{config.TEAM_PREFIX}':")
    for t in mine:
        print("  ", t, f"({len(md.topics[t].partitions)} partitions)")
    needed = [config.topic(k) for k in ("raw-telemetry", "vehicle-state", "fleet-events", "alerts")]
    missing = [t for t in needed if t not in md.topics]
    if missing:
        print("Create these topics in the Condense Kafka portal:", ", ".join(missing))
    else:
        print("All FleetPulse topics exist.")


if __name__ == "__main__":
    main()
