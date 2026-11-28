"""FleetPulse dashboard backend (FastAPI).

Receives the Condense pipeline's outputs and pushes a live fleet snapshot to
browsers over a WebSocket once a second.

Data sources (DASHBOARD_SOURCE):
  kafka  consume <prefix>.vehicle-state, <prefix>.fleet-events, <prefix>.alerts
         straight from the Condense-managed Kafka cluster (default)
  http   only accept pushes from Condense HTTPS output connectors at
         POST /ingest/state | /ingest/events | /ingest/alerts?token=...
  local  run the pipeline code in-process with no Kafka (development only,
         clearly labelled in the UI as NOT Condense)

The /ingest endpoints are always available, so kafka and http can be combined.

Run:  uvicorn dashboard.server:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from fleetpulse import config, fleet_data

log = logging.getLogger("fleetpulse.dashboard")
logging.basicConfig(level=config.env("LOG_LEVEL", default="INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")

STATIC = Path(__file__).resolve().parent / "static"
SOURCE = (config.env("DASHBOARD_SOURCE", default="kafka") or "kafka").lower()
INGEST_TOKEN = config.env("INGEST_TOKEN")
OFFLINE_AFTER_S = config.env_float("OFFLINE_AFTER_S", default=45)
SHIFT_HOURS = config.env_float("SHIFT_HOURS_PER_DAY", default=10)
WORK_DAYS = config.env_float("WORK_DAYS_PER_MONTH", default=26)
ALERT_DEDUP_S = 60

TOPICS = {
    config.env("STATE_TOPIC", default=config.topic("vehicle-state")): "state",
    config.env("EVENTS_TOPIC", default=config.topic("fleet-events")): "events",
    config.env("ALERTS_TOPIC", default=config.topic("alerts")): "alerts",
}

SEVERITY_RANK = {"critical": 3, "high": 2, "medium": 1, "info": 0}


def _first(d: dict, *keys, default=None):
    for k in keys:
        if k in d and d[k] not in (None, ""):
            return d[k]
    return default


class FleetState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.vehicles: dict[str, dict] = {}
        self.events: deque = deque(maxlen=400)
        self.recent: deque = deque()  # wall times of received messages
        self.totals = {"state": 0, "insight": 0, "event": 0, "condense_alert": 0}
        self.via: dict[str, float] = {}
        self.latency: deque = deque(maxlen=300)
        self.seq = 0

    # --------------------------------------------------------- ingest ----
    def ingest(self, msg: dict, via: str, channel: str | None = None) -> None:
        if not isinstance(msg, dict):
            return
        now = time.time()
        with self.lock:
            self.via[via] = now
            self.recent.append(now)
            kind = msg.get("type")
            if channel == "alerts" or (kind not in ("vehicle_state", "vehicle_insight", "event")):
                self._alert(msg, now, via)
            elif kind == "vehicle_state":
                self._state(msg, now)
            elif kind == "vehicle_insight":
                self.totals["insight"] += 1
                v = self._vehicle(msg["device_id"])
                v["insight"] = msg
            else:
                self.totals["event"] += 1
                self._add_event(msg, now)

    def _vehicle(self, dev: str) -> dict:
        return self.vehicles.setdefault(dev, {"state": {}, "insight": {}, "trail": deque(maxlen=180),
                                              "last_seen": 0.0, "alerts": 0})

    def _state(self, msg: dict, now: float) -> None:
        self.totals["state"] += 1
        v = self._vehicle(msg["device_id"])
        v["state"] = msg
        v["last_seen"] = now
        lat, lon = msg.get("lat"), msg.get("lon")
        if lat is not None and lon is not None:
            trail = v["trail"]
            if not trail or abs(trail[-1][0] - lat) + abs(trail[-1][1] - lon) > 0.00012:
                trail.append((round(lat, 5), round(lon, 5)))
        ts = msg.get("ts")
        if isinstance(ts, (int, float)):
            lat_ms = now * 1000 - ts
            if 0 <= lat_ms < 60_000:
                self.latency.append(lat_ms)

    def _add_event(self, ev: dict, now: float) -> None:
        self.seq += 1
        ev = dict(ev)
        ev["id"] = self.seq
        ev["received_at"] = now
        ev.setdefault("count", 1)
        dev = ev.get("device_id")
        if dev in self.vehicles:
            self.vehicles[dev]["alerts"] += 1
        if dev and dev in self.vehicles and not ev.get("vehicle_name"):
            ev["vehicle_name"] = self.vehicles[dev]["state"].get("vehicle_name", dev)
        self.events.appendleft(ev)

    def _alert(self, raw: dict, now: float, via: str) -> None:
        """Normalise an alert from Condense's prebuilt Alert utility.

        Its exact output shape isn't documented, so look for the original
        vehicle fields in the message itself or one nested level down.
        """
        self.totals["condense_alert"] += 1
        flat = dict(raw)
        for key in ("data", "payload", "message", "value", "record", "original", "event_data"):
            inner = raw.get(key)
            if isinstance(inner, str):
                try:
                    inner = json.loads(inner)
                except ValueError:
                    inner = None
            if isinstance(inner, dict):
                flat = {**inner, **{k: v for k, v in raw.items() if k != key}}
                break
        dev = _first(flat, "device_id", "deviceId", "vehicle_id", "group_by_value", "key", default="unknown")
        name = _first(flat, "alert_name", "alertName", "rule_name", "ruleName", "alert_title", "title", "name")
        speed = flat.get("speed_kmph")
        if not name or not isinstance(name, str):
            if isinstance(speed, (int, float)) and speed > config.SPEED_LIMIT_KMPH:
                name = "OVERSPEED"
            elif flat.get("status") == "IDLE":
                name = "LONG_IDLE"
            else:
                name = "CONDENSE_ALERT"
        label = name.upper().replace(" ", "_")
        sev = "high" if "SPEED" in label else "medium"
        vname = flat.get("vehicle_name") or (self.vehicles.get(dev, {}).get("state", {}).get("vehicle_name")) or dev
        if "SPEED" in label and isinstance(speed, (int, float)):
            text = f"{vname} over {config.SPEED_LIMIT_KMPH:.0f} km/h ({speed:.0f} km/h)"
        elif "IDLE" in label:
            mins = (flat.get("status_duration_s") or 0) / 60
            text = f"{vname} idling with engine on" + (f" for {mins:.1f} min" if mins else "")
        else:
            text = f"{vname}: {name}"
        # The Alert utility may fire repeatedly while a condition holds: fold repeats.
        for ev in list(self.events)[:60]:
            if ev.get("device_id") == dev and ev.get("event") == label and now - ev["received_at"] < ALERT_DEDUP_S:
                ev["count"] = ev.get("count", 1) + 1
                ev["received_at"] = now
                ev["message"] = text
                return
        self._add_event({
            "type": "event", "event": label, "severity": sev, "device_id": dev, "vehicle_name": vname,
            "driver": flat.get("driver"), "ts": flat.get("ts"), "lat": flat.get("lat"), "lon": flat.get("lon"),
            "message": text, "source": "condense-alert-utility", "details": {"raw": raw},
        }, now)

    # ------------------------------------------------------- snapshot ----
    def snapshot(self) -> dict:
        now = time.time()
        with self.lock:
            while self.recent and now - self.recent[0] > 10:
                self.recent.popleft()
            vehicles = []
            for dev, v in self.vehicles.items():
                s, ins = v["state"], v["insight"]
                if not s:
                    continue
                ago = now - v["last_seen"]
                vehicles.append({
                    "device_id": dev,
                    "vehicle_name": s.get("vehicle_name", dev),
                    "reg_no": s.get("reg_no", dev),
                    "driver": s.get("driver"),
                    "status": "OFFLINE" if ago > OFFLINE_AFTER_S else s.get("status"),
                    "reported_status": s.get("status"),
                    "lat": s.get("lat"), "lon": s.get("lon"),
                    "speed_kmph": s.get("speed_kmph"), "heading": s.get("heading"),
                    "fuel_pct": s.get("fuel_pct"), "trip_km": s.get("trip_km"),
                    "utilization_pct": s.get("utilization_pct"),
                    "idle_cost_inr": s.get("idle_cost_inr", 0), "idle_fuel_l": s.get("idle_fuel_l", 0),
                    "idle_s": s.get("idle_s", 0), "moving_s": s.get("moving_s", 0), "stopped_s": s.get("stopped_s", 0),
                    "status_duration_s": s.get("status_duration_s"),
                    "dest_name": s.get("dest_name"), "trip_dir": s.get("trip_dir"), "trip_phase": s.get("trip_phase"),
                    "route_id": s.get("route_id"), "promised_arrival_ts": s.get("promised_arrival_ts"),
                    "dropped_packets": s.get("dropped_packets", 0),
                    "driver_score": ins.get("driver_score"), "harsh_brakes": ins.get("harsh_brakes"),
                    "overspeed_s": ins.get("overspeed_s"), "violations": ins.get("violations"),
                    "zones": ins.get("zones") or [], "eta": ins.get("eta"),
                    "last_seen_s": round(ago, 1), "alerts": v["alerts"],
                    "trail": list(v["trail"])[-120:],
                })
            events = [{k: e.get(k) for k in ("id", "event", "severity", "device_id", "vehicle_name", "driver",
                                              "ts", "lat", "lon", "message", "source", "count", "received_at")}
                      for e in list(self.events)[:100]]
            rate = len(self.recent) / 10
            lat = sorted(self.latency)
            via = {k: round(now - t, 1) for k, t in self.via.items()}
            totals = dict(self.totals)
            recent_events = [e for e in self.events if now - e["received_at"] < 900]
        vehicles.sort(key=lambda x: x["vehicle_name"])
        return {
            "server_time": now,
            "source_mode": SOURCE,
            "via": via,
            "msgs_per_sec": round(rate, 1),
            "latency_ms_p50": round(lat[len(lat) // 2]) if lat else None,
            "totals": totals,
            "kpis": _kpis(vehicles, recent_events),
            "vehicles": vehicles,
            "events": events,
        }


def _kpis(vehicles: list[dict], recent_events: list[dict]) -> dict:
    counts = {k: 0 for k in ("MOVING", "IDLE", "STOPPED", "OFFLINE")}
    for v in vehicles:
        counts[v["status"]] = counts.get(v["status"], 0) + 1
    tracked_h = sum((v["idle_s"] or 0) + (v["moving_s"] or 0) + (v["stopped_s"] or 0) for v in vehicles) / 3600
    idle_cost = sum(v["idle_cost_inr"] or 0 for v in vehicles)
    per_vehicle_hour = idle_cost / tracked_h if tracked_h > 0.05 else 0
    enroute = [v for v in vehicles if v.get("eta")]
    on_time = [v for v in enroute if v["eta"].get("on_time")]
    scores = [v["driver_score"] for v in vehicles if v.get("driver_score") is not None]
    utils = [v["utilization_pct"] for v in vehicles if v.get("utilization_pct") is not None]
    return {
        "vehicles": len(vehicles),
        "online": len(vehicles) - counts["OFFLINE"],
        "status_counts": counts,
        "utilization_pct": round(sum(utils) / len(utils), 1) if utils else None,
        "idle_cost_inr": round(idle_cost, 2),
        "idle_fuel_l": round(sum(v["idle_fuel_l"] or 0 for v in vehicles), 2),
        "idle_cost_month_inr": round(per_vehicle_hour * len(vehicles) * SHIFT_HOURS * WORK_DAYS),
        "on_time_pct": round(100 * len(on_time) / len(enroute)) if enroute else None,
        "late_count": len(enroute) - len(on_time),
        "enroute": len(enroute),
        "avg_driver_score": round(sum(scores) / len(scores)) if scores else None,
        "alerts_15m": len(recent_events),
        "critical_15m": sum(1 for e in recent_events if e.get("severity") == "critical"),
        "km_total": round(sum(v["trip_km"] or 0 for v in vehicles), 1),
        "dropped_packets": sum(v["dropped_packets"] or 0 for v in vehicles),
        "assumptions": {"shift_hours_per_day": SHIFT_HOURS, "work_days_per_month": WORK_DAYS,
                        "diesel_inr_per_l": config.DIESEL_PRICE_INR, "idle_l_per_h": config.IDLE_FUEL_LPH},
    }


STATE = FleetState()
_stop = threading.Event()


# ------------------------------------------------------------ sources -----
def _kafka_thread() -> None:
    from confluent_kafka import Consumer, KafkaError

    backoff = 1.0
    while not _stop.is_set():
        consumer = None
        try:
            conf = config.kafka_conf()
            conf.update({"group.id": config.env("DASHBOARD_GROUP_ID", default=config.group("dashboard")),
                         "auto.offset.reset": config.env("KAFKA_AUTO_OFFSET_RESET", default="latest"),
                         "enable.auto.commit": True})
            consumer = Consumer(conf)
            consumer.subscribe(list(TOPICS))
            log.info("dashboard consuming %s", list(TOPICS))
            backoff = 1.0
            while not _stop.is_set():
                msg = consumer.poll(0.5)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.warning("kafka: %s", msg.error())
                    continue
                try:
                    data = json.loads(msg.value())
                except (TypeError, ValueError):
                    continue
                for item in data if isinstance(data, list) else [data]:
                    STATE.ingest(item, "kafka", TOPICS.get(msg.topic()))
        except Exception as exc:  # noqa: BLE001
            log.error("kafka consumer error: %s; retrying in %.0fs", exc, backoff)
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:  # noqa: BLE001
                    pass


def _local_thread() -> None:
    from fleetpulse.local_pipeline import LocalPipeline

    pipe = LocalPipeline(seed=config.env_int("SIM_SEED", default=42),
                         speedup=config.env_float("SIM_SPEEDUP", default=1.0), builtin_alerts=True)
    channel = {"vehicle-state": "state", "fleet-events": "events"}
    next_t = time.time()
    while not _stop.is_set():
        pipe.step(1.0, int(time.time() * 1000), lambda kind, m: STATE.ingest(m, "local", channel[kind]))
        next_t += 1.0
        time.sleep(max(0.0, next_t - time.time()))


# ---------------------------------------------------------------- app -----
clients: set[WebSocket] = set()


async def _broadcaster() -> None:
    while True:
        await asyncio.sleep(1.0)
        if not clients:
            continue
        payload = json.dumps(STATE.snapshot(), separators=(",", ":"), default=str)
        for ws in list(clients):
            try:
                await ws.send_text(payload)
            except Exception:  # noqa: BLE001
                clients.discard(ws)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    if SOURCE == "kafka":
        threading.Thread(target=_kafka_thread, daemon=True, name="kafka").start()
    elif SOURCE == "local":
        log.warning("LOCAL mode: in-process simulation, not Condense. Use for development only.")
        threading.Thread(target=_local_thread, daemon=True, name="local").start()
    task = asyncio.create_task(_broadcaster())
    yield
    _stop.set()
    task.cancel()


app = FastAPI(title="FleetPulse", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC), name="static")


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC / "index.html")


@app.get("/health")
def health() -> dict:
    return {"ok": True, "source": SOURCE, "totals": STATE.totals}


@app.get("/api/snapshot")
def snapshot() -> dict:
    return STATE.snapshot()


@app.get("/api/config")
def api_config() -> dict:
    routes = {}
    for rid, r in fleet_data.load_routes().items():
        pts, last = [], None
        for p in r.points:
            if last is None or abs(p[0] - last[0]) + abs(p[1] - last[1]) > 0.0008:
                pts.append([round(p[0], 5), round(p[1], 5)])
                last = p
        pts.append([round(r.points[-1][0], 5), round(r.points[-1][1], 5)])
        routes[rid] = pts
    return {
        "source_mode": SOURCE,
        "speed_limit_kmph": config.SPEED_LIMIT_KMPH,
        "zones": fleet_data.geofences(),
        "depot": fleet_data.DEPOT,
        "routes": routes,
        "vehicles": [{"device_id": v.device_id, "name": v.name, "reg_no": v.reg_display, "driver": v.driver,
                      "dest": fleet_data.HUBS[v.dest_id]["name"]} for v in fleet_data.VEHICLES],
        "topics": TOPICS,
    }


def _unwrap(obj, depth: int = 0):
    """Yield messages from whatever envelope an HTTPS connector posts."""
    if isinstance(obj, list):
        for x in obj:
            yield from _unwrap(x, depth + 1)
    elif isinstance(obj, (str, bytes)):
        try:
            yield from _unwrap(json.loads(obj), depth + 1)
        except ValueError:
            return
    elif isinstance(obj, dict):
        if "type" in obj or "device_id" in obj or depth > 3:
            yield obj
            return
        for key in ("records", "messages", "data", "payload", "value", "message", "body"):
            if key in obj:
                yield from _unwrap(obj[key], depth + 1)
                return
        yield obj


@app.post("/ingest")
@app.post("/ingest/{channel}")
async def ingest(request: Request, channel: str | None = None, token: str | None = None) -> dict:
    if INGEST_TOKEN and (token or request.headers.get("x-ingest-token")) != INGEST_TOKEN:
        raise HTTPException(status_code=401, detail="bad token")
    if channel not in (None, "state", "events", "alerts"):
        raise HTTPException(status_code=404, detail="unknown channel")
    raw = await request.body()
    items: list = []
    try:
        items = list(_unwrap(json.loads(raw)))
    except ValueError:
        for line in raw.decode("utf-8", "replace").splitlines():  # NDJSON
            if line.strip():
                items.extend(_unwrap(line))
    for item in items:
        STATE.ingest(item, "https", channel)
    return {"ok": True, "accepted": len(items)}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    await ws.accept()
    clients.add(ws)
    try:
        await ws.send_text(json.dumps(STATE.snapshot(), separators=(",", ":"), default=str))
        while True:
            await ws.receive_text()  # keep-alive pings from the browser
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(ws)
