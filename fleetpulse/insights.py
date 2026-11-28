"""Transform 2: fleet intelligence on top of vehicle state.

Input  : vehicle_state messages                (<prefix>.vehicle-state)
Output : vehicle_insight + event messages      (<prefix>.fleet-events)

Per vehicle, in real time:
  - Geofences       enter/exit of depot and delivery hubs; DELIVERY_ARRIVED
  - Restricted zone heavy-vehicle no-entry zone violations (CBD)
  - Fuel theft      fuel level drops sharply while parked
  - Harsh braking   deceleration beyond a threshold
  - Delivery ETA    remaining road distance / recent average speed, compared
                    with the promised arrival time -> DELAY_RISK early warning
  - Driver score    0-100 from harsh braking, overspeeding, idling, violations
  - Offline         device stopped reporting (checked on a timer)

Duration rules (overspeed for N seconds, idle for N minutes) are handled by
Condense's prebuilt Alert utility on the vehicle-state topic. Set
BUILTIN_DURATION_ALERTS=true to emit them from here instead.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field

from . import config, fleet_data, geo

ZONE_EXIT_BUFFER_M = 75
ETA_WINDOW_S = 600
PRIOR_KMPH = 25.0
PRIOR_S = 60.0
DELAY_REALERT_MIN = 15.0


@dataclass
class _IState:
    zones: set = field(default_factory=set)
    initialised: bool = False
    last_ts: int = 0
    last_seen_wall: int = 0
    offline: bool = False
    last_insight_ts: int = 0
    harsh: int = 0
    last_harsh_ts: int = 0
    overspeed_s: float = 0.0
    violations: int = 0
    fuel_hist: deque = field(default_factory=lambda: deque(maxlen=600))
    last_theft_ts: int = 0
    progress: deque = field(default_factory=lambda: deque(maxlen=800))  # (ts, trip_km)
    progress_trip: str | None = None
    delay_alerted: dict = field(default_factory=dict)  # trip_id -> delay (min) last alerted
    delay_over_count: int = 0
    arrived_trips: set = field(default_factory=set)
    overspeed_run_s: float = 0.0
    overspeed_alerted: bool = False
    idle_alerted_since: int = 0
    eta: dict = field(default_factory=dict)
    last_state: dict = field(default_factory=dict)


class Insights:
    def __init__(
        self,
        speed_limit: float | None = None,
        harsh_brake_mps2: float | None = None,
        fuel_drop_pct: float | None = None,
        fuel_window_s: float | None = None,
        offline_after_s: float | None = None,
        delay_threshold_min: float | None = None,
        insight_interval_s: float | None = None,
        builtin_duration_alerts: bool | None = None,
        overspeed_duration_s: float | None = None,
        long_idle_s: float | None = None,
    ) -> None:
        e = config
        self.speed_limit = speed_limit if speed_limit is not None else e.SPEED_LIMIT_KMPH
        self.harsh = harsh_brake_mps2 if harsh_brake_mps2 is not None else e.env_float("HARSH_BRAKE_MPS2", default=-3.5)
        self.fuel_drop = fuel_drop_pct if fuel_drop_pct is not None else e.env_float("FUEL_DROP_PCT", default=6.0)
        self.fuel_window_ms = 1000 * (fuel_window_s if fuel_window_s is not None else e.env_float("FUEL_WINDOW_S", default=180))
        self.offline_ms = 1000 * (offline_after_s if offline_after_s is not None else e.env_float("OFFLINE_AFTER_S", default=45))
        self.delay_min = delay_threshold_min if delay_threshold_min is not None else e.env_float("DELAY_THRESHOLD_MIN", default=5)
        self.insight_ms = 1000 * (insight_interval_s if insight_interval_s is not None else e.env_float("INSIGHT_INTERVAL_S", default=3))
        self.builtin = builtin_duration_alerts if builtin_duration_alerts is not None else e.env_bool("BUILTIN_DURATION_ALERTS", default=False)
        self.overspeed_dur = overspeed_duration_s if overspeed_duration_s is not None else e.env_float("OVERSPEED_DURATION_S", default=10)
        self.long_idle_s = long_idle_s if long_idle_s is not None else e.env_float("LONG_IDLE_S", default=120)
        self.zones = fleet_data.geofences()
        self.routes = fleet_data.load_routes()
        self.state: dict[str, _IState] = {}

    # ----------------------------------------------------------- helpers ---
    @staticmethod
    def _event(s: dict, name: str, severity: str, message: str, now_ms: int, **details) -> dict:
        return {
            "type": "event",
            "event": name,
            "severity": severity,  # critical | high | medium | info
            "device_id": s["device_id"],
            "vehicle_name": s.get("vehicle_name"),
            "driver": s.get("driver"),
            "ts": s.get("ts"),
            "lat": s.get("lat"),
            "lon": s.get("lon"),
            "message": message,
            "details": details,
            "source": "fleet-insights",
            "t_insight": now_ms,
            # Human-readable line. Also makes the message a valid body for a
            # Discord ("content") or Slack ("text") incoming webhook, so a
            # Condense HTTPS output connector can notify the fleet manager.
            "content": f"[{severity.upper()}] {name.replace('_', ' ').title()} | {message}",
            "text": f"[{severity.upper()}] {name.replace('_', ' ').title()} | {message}",
        }

    @staticmethod
    def _recent_speed(st: _IState, trip: str | None, ts: int, km: float) -> float:
        """Average speed over the last 10 min of this trip, stops included,
        blended with a 25 km/h prior so a truck that just pulled away from a
        stop isn't predicted to crawl the whole way."""
        if trip != st.progress_trip:
            st.progress.clear()
            st.progress_trip = trip
        st.progress.append((ts, km))
        while st.progress and ts - st.progress[0][0] > ETA_WINDOW_S * 1000:
            st.progress.popleft()
        t0, km0 = st.progress[0]
        secs = (ts - t0) / 1000
        metres = (km - km0) * 1000
        v_ms = (metres + PRIOR_KMPH / 3.6 * PRIOR_S) / (secs + PRIOR_S)
        return max(4.0, v_ms * 3.6)

    def _score(self, st: _IState, idle_s: float) -> int:
        score = 100.0
        score -= min(30.0, 4.0 * st.harsh)
        score -= min(30.0, st.overspeed_s / 6.0)
        score -= min(20.0, idle_s / 60.0 / 3.0)
        score -= min(30.0, 15.0 * st.violations)
        return int(max(0, round(score)))

    # ----------------------------------------------------------- process ---
    def process(self, s: dict, now_ms: int) -> list[dict]:
        if s.get("type") != "vehicle_state" or "device_id" not in s:
            return []
        dev = s["device_id"]
        st = self.state.setdefault(dev, _IState())
        ts = int(s["ts"])
        dt = (ts - st.last_ts) / 1000 if st.last_ts else 0.0
        if dt < 0:
            return []
        dt = min(dt, 30.0)
        out: list[dict] = []
        name = s.get("vehicle_name", dev)
        lat, lon = s["lat"], s["lon"]
        speed = float(s.get("speed_kmph") or 0)

        st.last_seen_wall = now_ms
        if st.offline:
            st.offline = False
            out.append(self._event(s, "DEVICE_ONLINE", "info", f"{name} is reporting again", now_ms))

        # -- geofences (with exit hysteresis so GPS noise doesn't flap) -------
        inside = set()
        for z in self.zones:
            d = geo.haversine_m(lat, lon, z["lat"], z["lon"])
            if d <= z["radius_m"] or (z["id"] in st.zones and d <= z["radius_m"] + ZONE_EXIT_BUFFER_M):
                inside.add(z["id"])
        if not st.initialised:
            st.zones = inside
            st.initialised = True
        else:
            for zid in inside - st.zones:
                z = next(z for z in self.zones if z["id"] == zid)
                if z["kind"] == "restricted":
                    st.violations += 1
                    out.append(self._event(s, "RESTRICTED_ZONE_ENTRY", "critical",
                                           f"{name} entered the {z['name']}", now_ms, zone=z["name"]))
                elif z["kind"] == "hub" and s.get("trip_dir") == "outbound" and zid == s.get("route_id") \
                        and s.get("trip_id") not in st.arrived_trips:
                    st.arrived_trips.add(s.get("trip_id"))
                    promised = s.get("promised_arrival_ts") or ts
                    late_min = (ts - promised) / 60000
                    on_time = late_min <= 0
                    msg = (f"{name} reached {z['name']} " +
                           ("on time" if on_time else f"{late_min:.0f} min late"))
                    out.append(self._event(s, "DELIVERY_ARRIVED", "info" if on_time else "medium", msg, now_ms,
                                           zone=z["name"], on_time=on_time, late_min=round(late_min, 1)))
                else:
                    out.append(self._event(s, "GEOFENCE_ENTER", "info", f"{name} entered {z['name']}", now_ms, zone=z["name"]))
            for zid in st.zones - inside:
                z = next(z for z in self.zones if z["id"] == zid)
                ev = "RESTRICTED_ZONE_EXIT" if z["kind"] == "restricted" else "GEOFENCE_EXIT"
                out.append(self._event(s, ev, "info", f"{name} left {z['name']}", now_ms, zone=z["name"]))
            st.zones = inside

        # -- harsh braking --------------------------------------------------
        accel = float(s.get("accel_mps2") or 0)
        if accel <= self.harsh and ts - st.last_harsh_ts > 20_000:
            st.harsh += 1
            st.last_harsh_ts = ts
            out.append(self._event(s, "HARSH_BRAKING", "medium",
                                   f"{name} braked hard ({accel:.1f} m/s²)", now_ms, accel_mps2=accel))

        # -- overspeed seconds (for driver score; optional built-in alert) ----
        if speed > self.speed_limit:
            st.overspeed_s += dt
            st.overspeed_run_s += dt
            if self.builtin and st.overspeed_run_s >= self.overspeed_dur and not st.overspeed_alerted:
                st.overspeed_alerted = True
                out.append(self._event(s, "OVERSPEED", "high",
                                       f"{name} over {self.speed_limit:.0f} km/h for {st.overspeed_run_s:.0f}s "
                                       f"({speed:.0f} km/h)", now_ms, speed_kmph=speed))
        else:
            st.overspeed_run_s = 0.0
            st.overspeed_alerted = False

        if self.builtin and s.get("status") == "IDLE" and (s.get("status_duration_s") or 0) >= self.long_idle_s \
                and st.idle_alerted_since != s.get("status_since"):
            st.idle_alerted_since = s.get("status_since")
            out.append(self._event(s, "LONG_IDLE", "medium",
                                   f"{name} idling with engine on for {s['status_duration_s'] / 60:.1f} min",
                                   now_ms, idle_s=s["status_duration_s"]))

        # -- fuel theft -----------------------------------------------------
        fuel = s.get("fuel_pct")
        if fuel is not None:
            if speed >= 2:
                st.fuel_hist.clear()
            else:
                st.fuel_hist.append((ts, float(fuel)))
                while st.fuel_hist and ts - st.fuel_hist[0][0] > self.fuel_window_ms:
                    st.fuel_hist.popleft()
                peak = max(f for _, f in st.fuel_hist)
                drop = peak - float(fuel)
                if drop >= self.fuel_drop and ts - st.last_theft_ts > 600_000:
                    st.last_theft_ts = ts
                    out.append(self._event(
                        s, "FUEL_THEFT_SUSPECTED", "critical",
                        f"{name}: fuel fell {drop:.1f}% while parked (engine "
                        f"{'on' if s.get('ignition') else 'off'})", now_ms,
                        drop_pct=round(drop, 1), litres=round(drop / 100 * 160, 1)))

        # -- ETA / delay risk -----------------------------------------------
        route = self.routes.get(s.get("route_id") or "")
        promised = s.get("promised_arrival_ts")
        if route and s.get("trip_phase") == "enroute" and promised:
            remaining_m = route.remaining_m(lat, lon, s.get("trip_dir") or "outbound")
            v = self._recent_speed(st, s.get("trip_id"), ts, float(s.get("trip_km") or 0))
            eta_ts = ts + int(remaining_m / (v / 3.6) * 1000)
            delay = (eta_ts - promised) / 60000
            st.eta = {"remaining_km": round(remaining_m / 1000, 2), "eta_ts": eta_ts,
                      "eta_min": round((eta_ts - ts) / 60000, 1), "delay_min": round(delay, 1),
                      "on_time": delay <= self.delay_min, "avg_kmph": round(v, 1)}
            trip = s.get("trip_id")
            st.delay_over_count = st.delay_over_count + 1 if delay > self.delay_min else 0
            last = st.delay_alerted.get(trip)
            if st.delay_over_count >= 2 and (last is None or delay >= last + DELAY_REALERT_MIN):
                st.delay_alerted[trip] = delay
                out.append(self._event(
                    s, "DELAY_RISK" if last is None else "DELAY_WORSENING", "high",
                    f"{name} will reach {s.get('dest_name')} ~{delay:.0f} min late "
                    f"(ETA {st.eta['eta_min']:.0f} min, avg {v:.0f} km/h)", now_ms,
                    delay_min=round(delay, 1), remaining_km=st.eta["remaining_km"]))
        elif s.get("trip_phase") != "enroute":
            st.eta = {}

        st.last_ts = ts
        st.last_state = s

        # -- periodic insight -----------------------------------------------
        if out or ts - st.last_insight_ts >= self.insight_ms:
            st.last_insight_ts = ts
            zone_names = [z["name"] for z in self.zones if z["id"] in st.zones]
            out.append({
                "type": "vehicle_insight",
                "device_id": dev,
                "ts": ts,
                "driver_score": self._score(st, float(s.get("idle_s") or 0)),
                "harsh_brakes": st.harsh,
                "overspeed_s": round(st.overspeed_s),
                "violations": st.violations,
                "zones": zone_names,
                "eta": st.eta or None,
                "t_insight": now_ms,
            })
        return out

    def tick(self, now_ms: int) -> list[dict]:
        out = []
        for dev, st in self.state.items():
            if not st.offline and st.last_seen_wall and now_ms - st.last_seen_wall > self.offline_ms:
                st.offline = True
                s = st.last_state or {"device_id": dev}
                name = s.get("vehicle_name", dev)
                out.append(self._event(s, "DEVICE_OFFLINE", "high",
                                       f"{name} stopped reporting {(now_ms - st.last_seen_wall) / 1000:.0f}s ago "
                                       f"(last seen near {s.get('lat', 0):.4f}, {s.get('lon', 0):.4f})", now_ms))
        return out
