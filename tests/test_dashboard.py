"""Dashboard backend: HTTPS-connector ingest, alert normalisation, snapshot."""

from __future__ import annotations

import importlib
import json

from fastapi.testclient import TestClient


def make_client(monkeypatch, token="s3cret"):
    monkeypatch.setenv("DASHBOARD_SOURCE", "http")
    monkeypatch.setenv("INGEST_TOKEN", token)
    import dashboard.server as server
    server = importlib.reload(server)
    return server, TestClient(server.app)


STATE = {"type": "vehicle_state", "device_id": "KA01AB4521", "vehicle_name": "Truck 01", "ts": 1,
         "lat": 12.99, "lon": 77.55, "speed_kmph": 72, "status": "MOVING", "idle_s": 10, "moving_s": 50,
         "stopped_s": 0, "idle_cost_inr": 0.45, "idle_fuel_l": 0.005, "utilization_pct": 83.3, "trip_km": 1.2}


def test_ingest_requires_token(monkeypatch):
    _, c = make_client(monkeypatch)
    assert c.post("/ingest/state", json=STATE).status_code == 401
    assert c.post("/ingest/state?token=s3cret", json=STATE).json() == {"ok": True, "accepted": 1}


def test_ingest_unwraps_envelopes(monkeypatch):
    _, c = make_client(monkeypatch)
    body = {"records": [{"value": json.dumps(STATE)}, {"value": STATE}]}
    assert c.post("/ingest/state?token=s3cret", json=body).json()["accepted"] == 2
    ndjson = json.dumps(STATE) + "\n" + json.dumps(STATE)
    r = c.post("/ingest/state?token=s3cret", content=ndjson, headers={"content-type": "application/x-ndjson"})
    assert r.json()["accepted"] == 2


def test_condense_alert_normalised_and_deduplicated(monkeypatch):
    server, c = make_client(monkeypatch)
    c.post("/ingest/state?token=s3cret", json=STATE)
    alert = {"alert_name": "Overspeed", "data": STATE}  # unknown shape from the Alert utility
    for _ in range(3):
        c.post("/ingest/alerts?token=s3cret", json=alert)
    snap = c.get("/api/snapshot").json()
    evs = [e for e in snap["events"] if e["event"] == "OVERSPEED"]
    assert len(evs) == 1 and evs[0]["count"] == 3
    assert evs[0]["source"] == "condense-alert-utility"
    assert "72 km/h" in evs[0]["message"]
    assert snap["via"]["https"] < 5
    assert snap["kpis"]["vehicles"] == 1


def test_alert_name_inferred_from_fields(monkeypatch):
    _, c = make_client(monkeypatch)
    c.post("/ingest/alerts?token=s3cret", json={**STATE, "speed_kmph": 0, "status": "IDLE", "status_duration_s": 180})
    ev = c.get("/api/snapshot").json()["events"][0]
    assert ev["event"] == "LONG_IDLE"


def test_config_endpoint(monkeypatch):
    _, c = make_client(monkeypatch)
    cfg = c.get("/api/config").json()
    assert len(cfg["vehicles"]) == 12
    assert any(z["kind"] == "restricted" for z in cfg["zones"])
    assert set(cfg["routes"]) and all(len(p) > 10 for p in cfg["routes"].values())
