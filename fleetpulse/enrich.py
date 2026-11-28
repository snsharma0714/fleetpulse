"""Transform 1: clean, enrich and track state per vehicle.

Input  : raw telemetry packets            (<prefix>.raw-telemetry)
Output : one vehicle_state per good packet (<prefix>.vehicle-state)

What it does, in order:
  1. Validate  - drop packets with no GPS fix, outside the service region,
                 impossible speeds, GPS jumps, duplicates and out-of-order data.
  2. Enrich    - join the vehicle registry (name, driver, vehicle type).
  3. State     - classify MOVING / IDLE (engine on, not moving) / STOPPED
                 (engine off) and keep per-vehicle running totals: distance,
                 time moving / idling / stopped, utilisation.
  4. Idle cost - litres and rupees burned while idling, live.
  5. Derive    - acceleration from consecutive speeds (used for harsh braking).

The output is flat JSON so Condense's prebuilt Alert and Split utilities can
filter on fields such as speed_kmph and status directly.
"""

from __future__ import annotations

from dataclasses import dataclass

from . import config, geo
from .fleet_data import VEHICLES_BY_ID

REGION = (12.70, 13.30, 77.30, 77.95)  # lat_min, lat_max, lon_min, lon_max (Bengaluru)
MAX_SPEED_KMPH = 160
MAX_GAP_S = 30  # longer gaps (device offline) are not counted as moving/idle time
JUMP_REANCHOR_AFTER = 3
REQUIRED = ("device_id", "ts", "lat", "lon", "speed_kmph")


@dataclass
class _VState:
    last_ts: int = 0
    last_lat: float | None = None
    last_lon: float | None = None
    last_speed: float = 0.0
    last_odo: float | None = None
    status: str = ""
    status_since: int = 0
    dist_m: float = 0.0
    moving_s: float = 0.0
    idle_s: float = 0.0
    stopped_s: float = 0.0
    dropped: int = 0
    accepted: int = 0
    jump_streak: int = 0


def classify(ignition: bool, speed_kmph: float) -> str:
    if not ignition:
        return "STOPPED"
    if speed_kmph < 3:
        return "IDLE"
    return "MOVING"


class Enricher:
    def __init__(self, idle_lph: float | None = None, diesel_inr: float | None = None) -> None:
        self.idle_lph = config.IDLE_FUEL_LPH if idle_lph is None else idle_lph
        self.diesel_inr = config.DIESEL_PRICE_INR if diesel_inr is None else diesel_inr
        self.state: dict[str, _VState] = {}
        self.drop_reasons: dict[str, int] = {}

    def _drop(self, st: _VState | None, reason: str) -> list[dict]:
        if st is not None:
            st.dropped += 1
        self.drop_reasons[reason] = self.drop_reasons.get(reason, 0) + 1
        return []

    def process(self, msg: dict, now_ms: int) -> list[dict]:
        if any(k not in msg for k in REQUIRED):
            return self._drop(None, "missing_fields")
        dev = str(msg["device_id"])
        st = self.state.setdefault(dev, _VState())
        try:
            ts = int(msg["ts"])
            lat, lon = float(msg["lat"]), float(msg["lon"])
            speed = float(msg["speed_kmph"])
        except (TypeError, ValueError):
            return self._drop(st, "bad_types")
        ignition = bool(msg.get("ignition", speed > 0))

        # 1. validate
        if lat == 0.0 and lon == 0.0 or msg.get("gps_fix") is False:
            return self._drop(st, "no_gps_fix")
        if not (REGION[0] <= lat <= REGION[1] and REGION[2] <= lon <= REGION[3]):
            return self._drop(st, "out_of_region")
        if speed < 0 or speed > MAX_SPEED_KMPH:
            return self._drop(st, "impossible_speed")
        if ts <= st.last_ts:
            return self._drop(st, "duplicate_or_out_of_order")
        dt = (ts - st.last_ts) / 1000 if st.last_ts else 0.0
        step_m = 0.0
        if st.last_lat is not None:
            step_m = geo.haversine_m(st.last_lat, st.last_lon, lat, lon)
            if 0 < dt <= MAX_GAP_S and step_m / dt * 3.6 > 200 and step_m > 500:
                # A single wild fix is dropped. If the device keeps reporting the
                # new place (device restarted / was relocated), re-anchor to it.
                st.jump_streak += 1
                if st.jump_streak <= JUMP_REANCHOR_AFTER:
                    return self._drop(st, "gps_jump")
                step_m = 0.0
                st.last_odo = None
        st.jump_streak = 0

        # 3. state + totals (time since last packet is credited to the previous status)
        status = classify(ignition, speed)
        accel = 0.0
        if st.last_ts and 0 < dt <= MAX_GAP_S:
            if st.status == "MOVING":
                st.moving_s += dt
            elif st.status == "IDLE":
                st.idle_s += dt
            elif st.status == "STOPPED":
                st.stopped_s += dt
            accel = (speed - st.last_speed) / 3.6 / dt
        if st.last_ts and dt > 0:
            # Distance: trust the device odometer (CAN) when it is sane; summing
            # noisy GPS points over-counts badly at low speed. The odometer also
            # covers distance driven while the device was offline.
            odo = msg.get("odometer_km")
            odo_delta = None
            if odo is not None and st.last_odo is not None:
                odo_delta = (float(odo) - st.last_odo) * 1000
                if not (0 <= odo_delta <= MAX_SPEED_KMPH / 3.6 * dt + 5):
                    odo_delta = None
            if odo_delta is not None:
                st.dist_m += odo_delta
            elif dt <= MAX_GAP_S:
                st.dist_m += (speed + st.last_speed) / 2 / 3.6 * dt
        if msg.get("odometer_km") is not None:
            st.last_odo = float(msg["odometer_km"])
        if status != st.status:
            st.status = status
            st.status_since = ts
        st.last_ts, st.last_lat, st.last_lon, st.last_speed = ts, lat, lon, speed
        st.accepted += 1

        # 2. enrich from the vehicle registry
        reg = VEHICLES_BY_ID.get(dev)
        tracked = st.moving_s + st.idle_s + st.stopped_s
        idle_l = st.idle_s / 3600 * self.idle_lph

        out = {
            "type": "vehicle_state",
            "device_id": dev,
            "vehicle_name": reg.name if reg else dev,
            "reg_no": reg.reg_display if reg else dev,
            "driver": reg.driver if reg else "Unassigned",
            "vehicle_type": reg.vehicle_type if reg else "Unknown",
            "ts": ts,
            "lat": lat,
            "lon": lon,
            "speed_kmph": round(speed, 1),
            "heading": msg.get("heading"),
            "ignition": ignition,
            "fuel_pct": msg.get("fuel_pct"),
            "odometer_km": msg.get("odometer_km"),
            "engine_rpm": msg.get("engine_rpm"),
            "status": status,
            "status_since": st.status_since,
            "status_duration_s": round((ts - st.status_since) / 1000, 1),
            "accel_mps2": round(accel, 2),
            "trip_km": round(st.dist_m / 1000, 3),
            "moving_s": round(st.moving_s),
            "idle_s": round(st.idle_s),
            "stopped_s": round(st.stopped_s),
            "utilization_pct": round(100 * st.moving_s / tracked, 1) if tracked else 0.0,
            "idle_fuel_l": round(idle_l, 3),
            "idle_cost_inr": round(idle_l * self.diesel_inr, 2),
            "dropped_packets": st.dropped,
            "trip_id": msg.get("trip_id"),
            "route_id": msg.get("route_id"),
            "trip_dir": msg.get("trip_dir"),
            "trip_phase": msg.get("trip_phase"),
            "dest_name": msg.get("dest_name"),
            "promised_arrival_ts": msg.get("promised_arrival_ts"),
            "t_enriched": now_ms,
        }
        return [out]

    def tick(self, now_ms: int) -> list[dict]:
        return []
