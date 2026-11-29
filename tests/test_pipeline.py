"""Tests for the FleetPulse processing stages (no Kafka needed)."""

from __future__ import annotations

import collections

import pytest

from fleetpulse import fleet_data, geo
from fleetpulse.enrich import Enricher, classify
from fleetpulse.insights import Insights
from fleetpulse.local_pipeline import LocalPipeline

T0 = 1_800_000_000_000  # fixed epoch ms for deterministic tests
DEV = "KA01AB4521"


def pkt(ts_s: float, lat=12.99, lon=77.55, speed=30.0, ignition=True, fuel=60.0, odo=1000.0, **kw) -> dict:
    return {"device_id": DEV, "ts": int(T0 + ts_s * 1000), "lat": lat, "lon": lon, "speed_kmph": speed,
            "ignition": ignition, "fuel_pct": fuel, "odometer_km": odo, **kw}


# ------------------------------------------------------------------ geo ----
def test_haversine_known_distance():
    # Peenya depot -> MG Road is roughly 9-10 km as the crow flies
    d = geo.haversine_m(13.0285, 77.5197, 12.9756, 77.6050)
    assert 9_000 < d < 11_500


def test_point_along_endpoints():
    pts = [(12.9, 77.5), (12.91, 77.5)]
    cum = geo.cumulative_distances(pts)
    assert geo.point_along(pts, cum, 0)[:2] == pts[0]
    lat, lon, hdg = geo.point_along(pts, cum, cum[-1] * 2)
    assert (lat, lon) == pts[1] and abs(hdg - 0) < 1


def test_routes_load_and_only_violator_crosses_cbd():
    routes = fleet_data.load_routes()
    assert set(routes) == set(fleet_data.HUBS)
    zone = fleet_data.RESTRICTED_ZONE
    crossing = {rid for rid, r in routes.items() if any(geo.in_circle(a, b, zone) for a, b in r.points)}
    assert crossing == {"indiranagar"}


# --------------------------------------------------------------- enrich ----
def test_classify():
    assert classify(False, 0) == "STOPPED"
    assert classify(True, 1) == "IDLE"
    assert classify(True, 25) == "MOVING"


def test_enrich_drops_bad_packets():
    e = Enricher()
    assert e.process(pkt(0), T0)
    assert e.process(pkt(1, lat=0.0, lon=0.0), T0) == []          # no GPS fix
    assert e.process(pkt(1, lat=19.07, lon=72.87), T0) == []      # outside Bengaluru
    assert e.process(pkt(0), T0) == []                            # duplicate
    assert e.process(pkt(2, speed=400), T0) == []                 # impossible speed
    assert e.process({"device_id": DEV}, T0) == []                # missing fields
    assert set(e.drop_reasons) == {"no_gps_fix", "out_of_region", "duplicate_or_out_of_order",
                                   "impossible_speed", "missing_fields"}


def test_enrich_idle_cost_and_utilisation():
    e = Enricher(idle_lph=2.0, diesel_inr=100.0)
    e.process(pkt(0, speed=30, odo=1000.0), T0)
    e.process(pkt(60, speed=0, odo=1000.5), T0)  # 60 s moving, now idle
    out = e.process(pkt(60 + 1800, speed=0, odo=1000.5), T0)[0]  # gap > 30 s isn't counted
    assert out["moving_s"] == 0 and out["idle_s"] == 0
    e2 = Enricher(idle_lph=2.0, diesel_inr=100.0)
    last = None
    for i in range(0, 121):
        last = e2.process(pkt(i, speed=0, odo=1000.0), T0)[0]  # 120 s idling
    assert last["status"] == "IDLE"
    assert last["idle_s"] == 120
    # 120 s at 2 L/h = 0.0667 L -> Rs 6.67
    assert last["idle_cost_inr"] == pytest.approx(6.67, abs=0.01)
    assert last["utilization_pct"] == 0.0


def test_enrich_uses_odometer_not_gps_noise():
    e = Enricher()
    out = None
    for i in range(0, 61):
        jitter = 0.00003 * (1 if i % 2 else -1)  # ~3 m zig-zag GPS noise
        out = e.process(pkt(i, lat=12.99 + jitter, speed=9, odo=1000 + i * 0.0025), T0)[0]
    assert out["trip_km"] == pytest.approx(0.15, abs=0.005)


def test_enrich_reanchors_after_device_relocation():
    e = Enricher()
    e.process(pkt(0, lat=12.99, lon=77.55), T0)
    far = dict(lat=12.90, lon=77.65)  # ~15 km away one second later
    assert e.process(pkt(1, **far), T0) == []      # single wild fix dropped
    assert e.process(pkt(2, **far), T0) == []
    assert e.process(pkt(3, **far), T0) == []
    out = e.process(pkt(4, **far), T0)             # consistent -> re-anchored
    assert out and out[0]["lat"] == 12.90
    assert e.process(pkt(5, lat=12.9001, lon=77.6501), T0)


def test_enrich_registry_join():
    out = Enricher().process(pkt(0), T0)[0]
    assert out["vehicle_name"] == "Truck 01" and out["driver"] == "Ramesh K"


# ------------------------------------------------------------- insights ----
def state(ts_s, **kw):
    e = {"type": "vehicle_state", "device_id": DEV, "vehicle_name": "Truck 01", "ts": int(T0 + ts_s * 1000),
         "lat": 12.99, "lon": 77.55, "speed_kmph": 30.0, "ignition": True, "fuel_pct": 60.0, "status": "MOVING",
         "accel_mps2": 0.0, "idle_s": 0, "trip_km": 0.0}
    e.update(kw)
    return e


def events(outs, name=None):
    evs = [o for o in outs if o.get("type") == "event"]
    return [e for e in evs if e["event"] == name] if name else evs


def test_restricted_zone_entry_once_with_hysteresis():
    ins = Insights()
    z = fleet_data.RESTRICTED_ZONE
    ins.process(state(0, lat=z["lat"] + 0.02, lon=z["lon"]), T0)
    out = ins.process(state(1, lat=z["lat"], lon=z["lon"]), T0)
    assert len(events(out, "RESTRICTED_ZONE_ENTRY")) == 1
    # Just outside the edge (within the exit buffer): still inside, no flapping
    edge_lat = z["lat"] + (z["radius_m"] + 30) / 111_320
    out = ins.process(state(2, lat=edge_lat, lon=z["lon"]), T0)
    assert events(out) == []
    out = ins.process(state(3, lat=z["lat"] + 0.02, lon=z["lon"]), T0)
    assert len(events(out, "RESTRICTED_ZONE_EXIT")) == 1


def test_harsh_braking_with_cooldown():
    ins = Insights()
    ins.process(state(0), T0)
    assert len(events(ins.process(state(1, accel_mps2=-5.0), T0), "HARSH_BRAKING")) == 1
    assert events(ins.process(state(2, accel_mps2=-5.0), T0), "HARSH_BRAKING") == []  # cooldown
    assert len(events(ins.process(state(30, accel_mps2=-5.0), T0), "HARSH_BRAKING")) == 1


def test_fuel_theft_when_parked_but_not_when_driving():
    ins = Insights()
    found = []
    for i in range(40):  # parked, fuel siphoned 0.3 %/s
        found += events(ins.process(state(i, speed_kmph=0, ignition=False, status="STOPPED", fuel_pct=60 - 0.3 * i), T0),
                        "FUEL_THEFT_SUSPECTED")
    assert len(found) == 1
    ins2 = Insights()
    for i in range(40):  # same drop while moving -> not theft logic
        assert events(ins2.process(state(i, speed_kmph=40, fuel_pct=60 - 0.3 * i), T0), "FUEL_THEFT_SUSPECTED") == []


def test_offline_detected_by_tick():
    ins = Insights(offline_after_s=45)
    ins.process(state(0), T0)
    assert ins.tick(T0 + 30_000) == []
    out = ins.tick(T0 + 50_000)
    assert len(events(out, "DEVICE_OFFLINE")) == 1
    assert ins.tick(T0 + 60_000) == []  # only once
    back = ins.process(state(61), T0 + 61_000)
    assert len(events(back, "DEVICE_ONLINE")) == 1


def test_builtin_duration_alerts_off_by_default():
    ins = Insights()
    outs = []
    for i in range(30):
        outs += ins.process(state(i, speed_kmph=80), T0)
    assert events(outs, "OVERSPEED") == []
    ins_on = Insights(builtin_duration_alerts=True, overspeed_duration_s=10)
    outs = []
    for i in range(30):
        outs += ins_on.process(state(i, speed_kmph=80), T0)
    assert len(events(outs, "OVERSPEED")) == 1


# ------------------------------------------------------------ end-to-end ---
def test_end_to_end_scenarios_fire():
    pipe = LocalPipeline(seed=42, start_s=1_800_000_000.0)
    seen = collections.Counter()
    first = {}

    def sink(_kind, m):
        if m.get("type") == "event":
            seen[m["event"]] += 1
            first.setdefault(m["event"], m["vehicle_name"])

    for _ in range(600):
        pipe.step(1.0, int(pipe.sim.t * 1000), sink)
    assert first["RESTRICTED_ZONE_ENTRY"] == "Truck 04"
    assert first["FUEL_THEFT_SUSPECTED"] == "Truck 06"
    assert first["DEVICE_OFFLINE"] == "Truck 12"
    assert first["DELIVERY_ARRIVED"] == "Truck 08"
    assert seen["RESTRICTED_ZONE_ENTRY"] == 1
    assert seen["DELAY_RISK"] >= 1 and seen["HARSH_BRAKING"] >= 2
    assert pipe.enrich.drop_reasons.get("no_gps_fix", 0) > 0


# ---------------------------------------------------------------- notify ---
def test_notify_formats_webhook_bodies():
    from fleetpulse.notify import WebhookFormatter
    ev = {"type": "event", "event": "FUEL_THEFT_SUSPECTED", "severity": "critical",
          "message": "Truck 06: fuel fell", "content": "[CRITICAL] Fuel Theft Suspected | Truck 06: fuel fell"}
    assert WebhookFormatter("discord").process(ev, T0) == [{"content": ev["content"], "username": "FleetPulse"}]
    assert WebhookFormatter("slack").process(ev, T0) == [{"text": ev["content"]}]
    assert WebhookFormatter("generic").process(ev, T0) == [ev]
    assert WebhookFormatter("discord").process({"type": "vehicle_insight"}, T0) == []


def test_notify_accepts_split_outputs_and_filters_severity():
    import json as _json
    from fleetpulse.notify import WebhookFormatter
    ev = {"type": "event", "event": "FUEL_THEFT_SUSPECTED", "severity": "critical",
          "message": "Truck 06: fuel fell", "content": "[CRITICAL] Fuel Theft Suspected | Truck 06: fuel fell"}
    want = [{"content": ev["content"], "username": "FleetPulse"}]
    fmt = WebhookFormatter("discord")
    assert fmt.process({"value": ev}, T0) == want                      # wrapped
    assert fmt.process({"data": _json.dumps(ev)}, T0) == want          # wrapped as a JSON string
    assert fmt.process({"content": "custom text"}, T0)[0]["content"] == "custom text"  # Split custom JSON
    assert fmt.process({"foo": 1}, T0) == []                           # nothing readable
    routine = {**ev, "severity": "info", "content": "[INFO] Geofence Enter | Truck 01"}
    assert fmt.process(routine, T0) == []                              # reading fleet-events directly
    assert WebhookFormatter("discord", severities="critical,high").process({**ev, "severity": "high"}, T0)
    assert WebhookFormatter("discord", severities="all").process(routine, T0)
