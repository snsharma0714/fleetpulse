"""Synthetic telematics generator (runs as a Condense custom Input Connector).

Simulates 12 delivery trucks driving real Bengaluru roads and emits one
telemetry packet per truck per second, shaped like a typical GPS/CAN
telematics device message. Each truck has a behaviour profile so the demo
shows every pipeline feature within the first few minutes:

  normal         steady city driving, signal stops, deliveries
  aggressive     sustained overspeeding and harsh braking
  idler          long engine-on idling at stops and while unloading
  violator       takes a shortcut through the restricted CBD zone
  fuel_theft     parks with ignition off while fuel is siphoned
  traffic        crawls in congestion, so its delivery will be late
  offline_glitch device drops off the network now and then

A small share of packets is deliberately bad (no GPS fix, duplicates) so the
cleaning stage in the pipeline has real work to do. All data is synthetic.
"""

from __future__ import annotations

import random
import time

from . import fleet_data, geo
from .fleet_data import Route, Vehicle

PLANNED_KMPH = 22.0  # average speed dispatch uses to promise arrival times
KMPL = 6.0  # moving fuel economy, km per litre
IDLE_LPH = 1.8
BAD_FIX_P = 0.015
DUPLICATE_P = 0.01

PROFILES = {
    "normal": (28, 45),
    "aggressive": (45, 58),
    "idler": (25, 40),
    "violator": (30, 45),
    "fuel_theft": (28, 42),
    "traffic": (5, 13),
    "offline_glitch": (28, 45),
}


class TruckSim:
    def __init__(self, vehicle: Vehicle, route: Route, rng: random.Random, t0: float) -> None:
        self.v = vehicle
        self.route = route
        self.rng = rng
        self.profile = vehicle.profile
        self.v_min, self.v_max = PROFILES.get(self.profile, PROFILES["normal"])
        self.direction = "outbound"
        self.pos_m = 0.0
        self.speed = 0.0
        self.target = rng.uniform(self.v_min, self.v_max)
        self.next_target_change = t0 + rng.uniform(5, 15)
        self.ignition = True
        self.fuel = rng.uniform(45, 90)
        self.odo = rng.uniform(20_000, 90_000)
        self.seq = 0
        self.trip_n = 0
        self.trip_id = ""
        self.trip_start = t0
        self.promised = t0
        # stops
        self.stopping: str | None = None  # kind of stop we are braking for
        self.hold: str | None = None  # kind of stop we are holding at
        self.hold_until = 0.0
        self.hold_len = 0.0
        self.next_stop_at = rng.uniform(1200, 3000)
        self.first_stop = True
        # scripted behaviour timers
        self.overspeed_until = 0.0
        self.next_overspeed = t0 + rng.uniform(15, 35)
        self.harsh_until = 0.0
        self.next_harsh = t0 + rng.uniform(40, 70)
        self.next_theft = t0 + 75
        self.theft_drain_left = 0.0
        self.offline_until = 0.0
        self.next_offline = t0 + 100
        self.last_packet: dict | None = None
        self.run_id = f"{int(t0) % 100000:05d}"  # unique trip ids per generator run
        self._place_initial(t0)

    # ------------------------------------------------------------ setup ---
    def _place_initial(self, t0: float) -> None:
        length = self.route.length_m
        if self.profile == "violator":
            zone = fleet_data.RESTRICTED_ZONE
            entry = next((self.route.cum_m[i] for i, (la, lo) in enumerate(self.route.points)
                          if geo.in_circle(la, lo, zone)), length * 0.4)
            self.pos_m = max(0.0, entry - 1500)
            self.next_stop_at = self.pos_m + 4000  # don't stop before the zone
        elif self.profile == "traffic":
            self.pos_m = length * 0.35
        elif self.v.dest_id == "yelahanka":
            self.pos_m = 0.0  # starts parked at the depot, departs shortly
        elif self.v.dest_id == "hsr":
            self.pos_m = max(0.0, length - 900)  # about to reach its delivery hub
            self.next_stop_at = length + 1
        else:
            self.pos_m = length * self.rng.uniform(0.08, 0.6)
        if self.profile == "idler":
            self.next_stop_at = self.pos_m + self.rng.uniform(300, 900)  # long idle comes early
        elif self.profile != "violator" and self.v.dest_id != "hsr":
            self.next_stop_at = self.pos_m + self.rng.uniform(1200, 3000)
        self.trip_n = 1
        self.trip_id = f"{self.v.device_id}-{self.run_id}-T{self.trip_n:03d}"
        self.trip_start = t0 - self.pos_m / (PLANNED_KMPH / 3.6)
        self.promised = self.trip_start + length / (PLANNED_KMPH / 3.6)
        if self.pos_m == 0.0:
            self.hold, self.hold_until, self.hold_len = "depot", t0 + 45, 45
            self.ignition = False
        else:
            self.speed = self.target

    def _start_trip(self, t: float) -> None:
        self.direction = "return" if self.direction == "outbound" else "outbound"
        self.pos_m = 0.0
        self.trip_n += 1
        self.trip_id = f"{self.v.device_id}-{self.run_id}-T{self.trip_n:03d}"
        self.trip_start = t
        self.promised = t + self.route.length_m / (PLANNED_KMPH / 3.6)
        self.next_stop_at = self.rng.uniform(1200, 3000)

    # ------------------------------------------------------------- step ---
    def _begin_stop(self, kind: str) -> None:
        self.stopping = kind

    def _hold_duration(self, kind: str) -> float:
        r = self.rng
        if kind == "signal":
            if self.profile == "idler" and (self.first_stop or r.random() < 0.5):
                self.first_stop = False
                return r.uniform(150, 260)  # long engine-on wait
            self.first_stop = False
            return r.uniform(12, 40)
        if kind == "delivery":
            return r.uniform(120, 200) if self.profile == "idler" else r.uniform(90, 150)
        if kind == "depot":
            return r.uniform(60, 120)
        if kind == "theft":
            return 70.0
        return 20.0

    def step(self, dt: float, t: float) -> list[dict]:
        r = self.rng
        tank = self.v.tank_l

        if self.profile == "offline_glitch" and t >= self.next_offline:
            self.offline_until = t + 75
            self.next_offline = t + 480

        if self.hold:
            self.speed = 0.0
            if self.hold == "theft" and self.theft_drain_left > 0:
                drain = min(self.theft_drain_left, 13.0 / 35.0 * dt)
                self.fuel -= drain
                self.theft_drain_left -= drain
            if t >= self.hold_until:
                kind = self.hold
                self.hold = None
                self.ignition = True
                if kind == "delivery":
                    self._start_trip(t)
                elif kind == "depot":
                    if self.fuel < 50:
                        self.fuel = r.uniform(92, 97)
                    if self.pos_m >= self.route.length_m - 1 or self.direction == "return":
                        self._start_trip(t)
                else:
                    self.next_stop_at = self.pos_m + r.uniform(1200, 3000)
        else:
            length = self.route.length_m
            # choose target speed
            if t >= self.next_target_change:
                self.target = r.uniform(self.v_min, self.v_max)
                self.next_target_change = t + r.uniform(8, 20)
            target = self.target
            if self.profile == "aggressive":
                if t >= self.next_overspeed:
                    self.overspeed_until = t + r.uniform(30, 45)
                    self.next_overspeed = t + r.uniform(80, 120)
                if t < self.overspeed_until:
                    target = r.uniform(72, 86)
                if t >= self.next_harsh and self.speed > 35 and not self.stopping:
                    self.harsh_until = t + 2
                    self.next_harsh = t + r.uniform(60, 110)
            if self.profile == "fuel_theft" and t >= self.next_theft and not self.stopping:
                self.next_theft = t + 900
                self._begin_stop("theft")
            remaining = length - self.pos_m
            if remaining < 150:
                target = min(target, 15.0)
            if self.stopping:
                target = 0.0

            # accelerate / brake
            if t < self.harsh_until:
                self.speed = max(0.0, self.speed - 5.5 * 3.6 * dt)
            elif target > self.speed:
                self.speed = min(target, self.speed + 1.2 * 3.6 * dt)
            else:
                self.speed = max(target, self.speed - 2.5 * 3.6 * dt)
            if self.speed > 3 and not self.stopping:
                self.speed = max(0.0, self.speed + r.uniform(-0.8, 0.8))

            # move
            dist = self.speed / 3.6 * dt
            self.pos_m = min(length, self.pos_m + dist)
            self.odo += dist / 1000
            self.fuel -= dist / 1000 / KMPL / tank * 100

            # trigger stops
            if self.stopping is None:
                if self.pos_m >= length - 3:
                    self._begin_stop("delivery" if self.direction == "outbound" else "depot")
                elif self.pos_m >= self.next_stop_at:
                    self._begin_stop("signal")
            if self.stopping and self.speed <= 0.5:
                kind = self.stopping
                self.stopping = None
                self.speed = 0.0
                self.hold = kind
                self.hold_len = self._hold_duration(kind)
                self.hold_until = t + self.hold_len
                if kind in ("delivery", "depot", "theft"):
                    self.ignition = kind == "delivery" and self.profile == "idler"
                if kind == "theft":
                    self.theft_drain_left = r.uniform(12, 15)

        if self.ignition and self.speed < 3:
            self.fuel -= IDLE_LPH * dt / 3600 / tank * 100
        self.fuel = max(0.0, min(100.0, self.fuel))

        if t < self.offline_until:
            return []
        return self._packets(t)

    # ---------------------------------------------------------- packets ---
    def _location(self) -> tuple[float, float, float]:
        if self.direction == "outbound":
            lat, lon, hdg = self.route.position_at(self.pos_m)
        else:
            lat, lon, hdg = self.route.position_at(self.route.length_m - self.pos_m)
            hdg = (hdg + 180) % 360
        return lat, lon, hdg

    def _packets(self, t: float) -> list[dict]:
        r = self.rng
        lat, lon, hdg = self._location()
        # GPS noise ~3 m
        lat += r.gauss(0, 0.00002)
        lon += r.gauss(0, 0.00002)
        self.seq += 1
        moving = self.speed > 0.5
        phase = "enroute"
        if self.hold == "delivery":
            phase = "unloading"
        elif self.hold == "depot":
            phase = "at_depot"
        dest = fleet_data.HUBS[self.v.dest_id]["name"] if self.direction == "outbound" else fleet_data.DEPOT["name"]
        pkt = {
            "schema": "fleetpulse.telemetry.v1",
            "device_id": self.v.device_id,
            "seq": self.seq,
            "ts": int(t * 1000),
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "speed_kmph": round(self.speed, 1),
            "heading": round(hdg if moving else (self.last_packet or {}).get("heading", hdg), 1),
            "ignition": self.ignition,
            "fuel_pct": round(self.fuel, 2),
            "odometer_km": round(self.odo, 3),
            "engine_rpm": (0 if not self.ignition else int(750 + (self.speed * 28 if moving else 0) + r.uniform(-30, 30))),
            "battery_v": round(13.8 + r.uniform(-0.1, 0.1) if self.ignition else 12.5 + r.uniform(-0.1, 0.1), 2),
            "trip_id": self.trip_id,
            "route_id": self.route.route_id,
            "trip_dir": self.direction,
            "trip_phase": phase,
            "dest_name": dest,
            "promised_arrival_ts": int(self.promised * 1000),
        }
        out = [pkt]
        if r.random() < BAD_FIX_P:
            out = [{**pkt, "lat": 0.0, "lon": 0.0, "gps_fix": False}]
        elif self.last_packet is not None and r.random() < DUPLICATE_P:
            out.append(dict(self.last_packet))  # device re-sends an old packet
        self.last_packet = pkt
        return out


class Simulator:
    def __init__(self, seed: int = 42, speedup: float = 1.0, start_s: float | None = None,
                 vehicles: list[Vehicle] | None = None) -> None:
        self.t = start_s if start_s is not None else time.time()
        self.speedup = speedup
        # Real-time mode stamps packets with the wall clock at generation, so
        # downstream latency (generator -> Condense -> dashboard) is measurable.
        self.realtime = start_s is None and speedup == 1.0
        routes = fleet_data.load_routes()
        self.trucks = [
            TruckSim(v, routes[v.dest_id], random.Random(seed * 1000 + i), self.t)
            for i, v in enumerate(vehicles or fleet_data.VEHICLES)
        ]

    def step(self, interval_s: float = 1.0) -> list[dict]:
        if self.realtime:
            now = time.time()
            dt = min(5.0, max(0.05, now - self.t))
            self.t = now
            out: list[dict] = []
            for truck in self.trucks:
                out.extend(truck.step(dt, now))
            return out
        sim_dt = interval_s * self.speedup
        substeps = max(1, round(sim_dt))
        dt = sim_dt / substeps
        out: list[dict] = []
        for _ in range(substeps):
            self.t += dt
            for truck in self.trucks:
                out.extend(truck.step(dt, self.t))
        return out
