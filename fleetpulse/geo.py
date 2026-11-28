"""Small, dependency-free geo helpers."""

from __future__ import annotations

import bisect
import math

EARTH_R = 6_371_000.0


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_R * math.asin(min(1.0, math.sqrt(a)))


def fast_dist_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Equirectangular approximation; fine for city-scale distances."""
    x = math.radians(lon2 - lon1) * math.cos(math.radians((lat1 + lat2) / 2))
    y = math.radians(lat2 - lat1)
    return EARTH_R * math.hypot(x, y)


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360) % 360


def cumulative_distances(points: list[tuple[float, float]]) -> list[float]:
    cum = [0.0]
    for (a_lat, a_lon), (b_lat, b_lon) in zip(points, points[1:]):
        cum.append(cum[-1] + haversine_m(a_lat, a_lon, b_lat, b_lon))
    return cum


def point_along(points: list[tuple[float, float]], cum: list[float], dist_m: float) -> tuple[float, float, float]:
    """Interpolated (lat, lon, heading) at dist_m along a polyline."""
    if not points:
        raise ValueError("empty polyline")
    if len(points) == 1:
        return points[0][0], points[0][1], 0.0
    dist_m = max(0.0, min(dist_m, cum[-1]))
    i = bisect.bisect_right(cum, dist_m) - 1
    i = max(0, min(i, len(points) - 2))
    seg = cum[i + 1] - cum[i]
    t = 0.0 if seg <= 0 else (dist_m - cum[i]) / seg
    (a_lat, a_lon), (b_lat, b_lon) = points[i], points[i + 1]
    lat = a_lat + (b_lat - a_lat) * t
    lon = a_lon + (b_lon - a_lon) * t
    return lat, lon, bearing_deg(a_lat, a_lon, b_lat, b_lon)


def densify(points: list[tuple[float, float]], step_m: float = 40) -> list[tuple[float, float]]:
    out = [points[0]]
    for (a_lat, a_lon), (b_lat, b_lon) in zip(points, points[1:]):
        d = haversine_m(a_lat, a_lon, b_lat, b_lon)
        n = max(1, int(d // step_m))
        for k in range(1, n + 1):
            t = k / n
            out.append((a_lat + (b_lat - a_lat) * t, a_lon + (b_lon - a_lon) * t))
    return out


def in_circle(lat: float, lon: float, zone: dict) -> bool:
    return haversine_m(lat, lon, zone["lat"], zone["lon"]) <= zone["radius_m"]
