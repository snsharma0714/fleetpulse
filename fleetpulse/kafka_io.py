"""Kafka plumbing for Condense apps: resilient consume -> process -> produce loops.

The shared hackathon cluster gives no availability guarantee, so every loop
reconnects with exponential backoff instead of crashing.
"""

from __future__ import annotations

import json
import logging
import signal
import threading
import time
from typing import Callable, Iterable, Protocol

from . import config

log = logging.getLogger("fleetpulse.kafka")

_stop = threading.Event()


def install_signal_handlers() -> None:
    def _handler(signum, _frame):
        log.info("signal %s received, shutting down", signum)
        _stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _handler)
        except (ValueError, OSError):  # not main thread / unsupported on platform
            pass


def stopping() -> bool:
    return _stop.is_set()


class Processor(Protocol):
    def process(self, msg: dict, now_ms: int) -> list[dict]: ...
    def tick(self, now_ms: int) -> list[dict]: ...


def now_ms() -> int:
    return int(time.time() * 1000)


class Stats:
    def __init__(self) -> None:
        self.consumed = 0
        self.produced = 0
        self.bad_json = 0
        self.errors = 0
        self.started = time.time()

    def as_dict(self) -> dict:
        return {**self.__dict__, "uptime_s": round(time.time() - self.started)}


STATS = Stats()


def _make_producer():
    from confluent_kafka import Producer

    conf = config.kafka_conf()
    conf.update({"linger.ms": 20, "compression.type": "lz4", "acks": "1",
                 "message.timeout.ms": 30_000})
    return Producer(conf)


def _delivery(err, _msg) -> None:
    if err is not None:
        STATS.errors += 1
        log.warning("delivery failed: %s", err)


def produce_all(producer, out_topic: str, messages: Iterable[dict]) -> None:
    for m in messages:
        key = m.get("device_id")
        payload = json.dumps(m, separators=(",", ":"))
        while True:
            try:
                producer.produce(out_topic, value=payload, key=key, on_delivery=_delivery)
                STATS.produced += 1
                break
            except BufferError:
                producer.poll(0.5)  # local queue full: wait for deliveries
    producer.poll(0)


def run_transform(processor: Processor, in_topic: str, out_topic: str, group_id: str) -> None:
    """Consume JSON from in_topic, run the processor, produce JSON to out_topic."""
    from confluent_kafka import Consumer, KafkaError

    log.info("transform %s -> %s (group %s)", in_topic, out_topic, group_id)
    log.info("kafka config: %s", config.redacted(config.kafka_conf()))
    backoff = 1.0
    while not stopping():
        consumer = producer = None
        try:
            cconf = config.kafka_conf()
            cconf.update({
                "group.id": group_id,
                "auto.offset.reset": config.env("KAFKA_AUTO_OFFSET_RESET", default="latest"),
                "enable.auto.commit": True,
                "session.timeout.ms": 30_000,
            })
            consumer = Consumer(cconf)
            producer = _make_producer()
            consumer.subscribe([in_topic])
            last_tick = 0.0
            backoff = 1.0
            while not stopping():
                msg = consumer.poll(0.5)
                now = time.time()
                if now - last_tick >= 1.0:
                    last_tick = now
                    produce_all(producer, out_topic, processor.tick(now_ms()))
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    STATS.errors += 1
                    log.warning("consumer error: %s", msg.error())
                    if msg.error().fatal():
                        raise RuntimeError(str(msg.error()))
                    continue
                STATS.consumed += 1
                try:
                    data = json.loads(msg.value())
                except (TypeError, ValueError):
                    STATS.bad_json += 1
                    continue
                items = data if isinstance(data, list) else [data]
                for item in items:
                    if isinstance(item, dict):
                        produce_all(producer, out_topic, processor.process(item, now_ms()))
        except Exception as exc:  # noqa: BLE001 - keep the pipeline alive
            STATS.errors += 1
            log.error("transform loop error: %s; reconnecting in %.0fs", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
        finally:
            if producer is not None:
                producer.flush(5)
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:  # noqa: BLE001
                    pass


def run_source(step: Callable[[], list[dict]], out_topic: str, interval_s: float) -> None:
    """Call step() every interval_s and publish what it returns (input connector)."""
    log.info("source -> %s every %.2fs", out_topic, interval_s)
    log.info("kafka config: %s", config.redacted(config.kafka_conf()))
    backoff = 1.0
    while not stopping():
        producer = None
        try:
            producer = _make_producer()
            next_t = time.time()
            backoff = 1.0
            while not stopping():
                produce_all(producer, out_topic, step())
                next_t += interval_s
                delay = next_t - time.time()
                if delay > 0:
                    time.sleep(delay)
                else:
                    next_t = time.time()
        except Exception as exc:  # noqa: BLE001
            STATS.errors += 1
            log.error("source loop error: %s; reconnecting in %.0fs", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 30.0)
        finally:
            if producer is not None:
                producer.flush(5)
