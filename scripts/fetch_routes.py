"""Fetch road-following routes (depot -> each hub) and save data/routes.json.

Uses the public OSRM demo server (router.project-osrm.org), which serves
routes computed from OpenStreetMap data (ODbL, (c) OpenStreetMap contributors).
Only coordinates of public places are sent. Run once; the result is committed
so the pipeline never needs network access to a routing service.

    python scripts/fetch_routes.py
"""

from __future__ import annotations

import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from fleetpulse import fleet_data, geo  # noqa: E402

OSRM = "https://router.project-osrm.org/route/v1/driving/"


def fetch(points: list[tuple[float, float]]) -> list[tuple[float, float]]:
    coords = ";".join(f"{lon:.5f},{lat:.5f}" for lat, lon in points)
    url = f"{OSRM}{coords}?overview=full&geometries=geojson"
    req = urllib.request.Request(url, headers={"User-Agent": "fleetpulse-hackathon-demo/1.0"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        body = json.load(resp)
    if body.get("code") != "Ok":
        raise RuntimeError(body.get("message", body.get("code")))
    return [(c[1], c[0]) for c in body["routes"][0]["geometry"]["coordinates"]]


def thin(points: list[tuple[float, float]], min_gap_m: float = 25) -> list[tuple[float, float]]:
    out = [points[0]]
    for p in points[1:-1]:
        if geo.haversine_m(out[-1][0], out[-1][1], p[0], p[1]) >= min_gap_m:
            out.append(p)
    out.append(points[-1])
    return out


def main() -> None:
    depot = (fleet_data.DEPOT["lat"], fleet_data.DEPOT["lon"])
    routes = {}
    zone = fleet_data.RESTRICTED_ZONE
    for hub_id, hub in fleet_data.HUBS.items():
        waypoints = [depot] + list(fleet_data.ROUTE_VIA.get(hub_id, [])) + [(hub["lat"], hub["lon"])]
        pts = thin(fetch(waypoints))
        length = geo.cumulative_distances(pts)[-1]
        crosses = any(geo.in_circle(lat, lon, zone) for lat, lon in pts)
        routes[hub_id] = {"name": hub["name"], "length_m": round(length), "points": [[round(a, 6), round(b, 6)] for a, b in pts]}
        print(f"{hub_id:13s} {length/1000:6.1f} km  {len(pts):5d} pts  crosses_restricted={crosses}")
        time.sleep(1.0)  # be polite to the public demo server
    out = ROOT / "data" / "routes.json"
    out.parent.mkdir(exist_ok=True)
    payload = {
        "source": "OSRM demo server, OpenStreetMap data (c) OpenStreetMap contributors, ODbL",
        "depot": fleet_data.DEPOT,
        "routes": routes,
    }
    out.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
    print(f"saved {out}")


if __name__ == "__main__":
    main()
