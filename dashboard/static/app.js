/* FleetPulse dashboard: live map, KPIs, alerts and fleet table. */
(() => {
  "use strict";

  const STATUS_COLOR = { MOVING: "#22c55e", IDLE: "#f59e0b", STOPPED: "#60a5fa", OFFLINE: "#64748b" };
  const EVENT_LABEL = {
    RESTRICTED_ZONE_ENTRY: "No-entry zone violation",
    RESTRICTED_ZONE_EXIT: "Left no-entry zone",
    FUEL_THEFT_SUSPECTED: "Fuel theft suspected",
    DELAY_RISK: "Delivery delay risk",
    DELAY_WORSENING: "Delay getting worse",
    HARSH_BRAKING: "Harsh braking",
    OVERSPEED: "Overspeeding",
    LONG_IDLE: "Long idle (engine on)",
    DEVICE_OFFLINE: "Device offline",
    DEVICE_ONLINE: "Device back online",
    DELIVERY_ARRIVED: "Delivered",
    GEOFENCE_ENTER: "Entered geofence",
    GEOFENCE_EXIT: "Left geofence",
    CONDENSE_ALERT: "Condense alert",
  };
  const OPS_EVENTS = new Set(["DELIVERY_ARRIVED", "GEOFENCE_ENTER", "GEOFENCE_EXIT", "DEVICE_ONLINE", "RESTRICTED_ZONE_EXIT"]);
  const TOAST_EVENTS = new Set(["FUEL_THEFT_SUSPECTED", "RESTRICTED_ZONE_ENTRY"]);

  const $ = (id) => document.getElementById(id);
  const inr = (n, d = 0) => "₹" + Number(n || 0).toLocaleString("en-IN", { minimumFractionDigits: d, maximumFractionDigits: d });
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  const hhmmss = (t) => new Date(t * 1000).toLocaleTimeString("en-IN", { hour12: false });
  const shortNo = (name) => (name || "").replace(/^Truck\s*/i, "");
  const mins = (s) => (s >= 3600 ? `${(s / 3600).toFixed(1)} h` : s >= 60 ? `${Math.round(s / 60)} min` : `${Math.round(s)} s`);

  const app = {
    config: null, snap: null, selected: null, filter: "all",
    markers: {}, seen: new Set(), firstSnapshot: true,
    trailLine: null, routeLine: null, map: null,
  };

  // ------------------------------------------------------------- map ---
  function initMap() {
    const map = L.map("map", { zoomControl: true, attributionControl: true, preferCanvas: false })
      .setView([12.975, 77.6], 12);
    // Standard OpenStreetMap tiles, darkened with a CSS filter (see style.css).
    L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
      maxZoom: 19,
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a> contributors',
    }).addTo(map);
    app.map = map;
  }

  function drawZones(cfg) {
    app.map.fitBounds(cfg.zones.map((z) => [z.lat, z.lon]), { padding: [30, 30] });
    for (const z of cfg.zones) {
      const style = z.kind === "restricted"
        ? { color: "#ef4444", weight: 2, dashArray: "6 6", fillColor: "#ef4444", fillOpacity: 0.12 }
        : z.kind === "depot"
          ? { color: "#a78bfa", weight: 1.5, fillColor: "#a78bfa", fillOpacity: 0.12 }
          : { color: "#38bdf8", weight: 1, fillColor: "#38bdf8", fillOpacity: 0.08 };
      L.circle([z.lat, z.lon], { radius: z.radius_m, ...style })
        .bindTooltip(z.name, { direction: "top", className: "zone-tip" })
        .addTo(app.map);
    }
  }

  function truckIcon(v, alerting, selected) {
    const color = STATUS_COLOR[v.status] || "#94a3b8";
    const rot = Number(v.heading || 0);
    const arrow = v.status === "MOVING"
      ? `<path d="M15 3 L23 23 L15 18.5 L7 23 Z" fill="${color}" stroke="#0b0f14" stroke-width="1.6" stroke-linejoin="round"/>`
      : `<circle cx="15" cy="15" r="8" fill="${color}" stroke="#0b0f14" stroke-width="2"/>`;
    const cls = `truck${alerting ? " alerting" : ""}${selected ? " selected" : ""}`;
    return L.divIcon({
      className: "",
      iconSize: [30, 30], iconAnchor: [15, 15],
      html: `<div class="${cls}"><svg viewBox="0 0 30 30" style="transform:rotate(${rot}deg)">${arrow}</svg><span class="lbl">${esc(shortNo(v.vehicle_name))}</span></div>`,
    });
  }

  function recentCritical(dev) {
    const now = app.snap.server_time;
    return app.snap.events.some((e) => e.device_id === dev && (e.severity === "critical" || e.severity === "high") && now - e.received_at < 45);
  }

  function updateMarkers() {
    for (const v of app.snap.vehicles) {
      if (v.lat == null) continue;
      const key = [v.status, Math.round((v.heading || 0) / 10), recentCritical(v.device_id), app.selected === v.device_id].join("|");
      let m = app.markers[v.device_id];
      if (!m) {
        m = L.marker([v.lat, v.lon], { icon: truckIcon(v, false, false), riseOnHover: true }).addTo(app.map);
        m.on("click", () => select(v.device_id, true));
        m._key = "";
        app.markers[v.device_id] = m;
      }
      m.setLatLng([v.lat, v.lon]);
      if (m._key !== key) {
        m.setIcon(truckIcon(v, recentCritical(v.device_id), app.selected === v.device_id));
        m._key = key;
      }
      m.setZIndexOffset(app.selected === v.device_id ? 1000 : v.status === "OFFLINE" ? -100 : 0);
    }
  }

  function updateSelectedOverlays() {
    const v = app.snap.vehicles.find((x) => x.device_id === app.selected);
    if (!v) {
      if (app.trailLine) { app.trailLine.remove(); app.trailLine = null; }
      if (app.routeLine) { app.routeLine.remove(); app.routeLine = null; }
      return;
    }
    const route = app.config.routes[v.route_id];
    if (route && (!app.routeLine || app.routeLine._rid !== v.route_id)) {
      if (app.routeLine) app.routeLine.remove();
      app.routeLine = L.polyline(route, { color: "#94a3b8", weight: 3, opacity: 0.45, dashArray: "2 8" }).addTo(app.map);
      app.routeLine._rid = v.route_id;
    }
    if (!app.trailLine) app.trailLine = L.polyline([], { color: STATUS_COLOR.MOVING, weight: 4, opacity: 0.85 }).addTo(app.map);
    app.trailLine.setLatLngs(v.trail || []);
  }

  function select(dev, pan) {
    app.selected = app.selected === dev && !pan ? null : dev;
    if (app.routeLine) { app.routeLine.remove(); app.routeLine = null; }
    if (app.trailLine) { app.trailLine.remove(); app.trailLine = null; }
    const v = app.snap && app.snap.vehicles.find((x) => x.device_id === dev);
    if (v && pan) app.map.flyTo([v.lat, v.lon], Math.max(app.map.getZoom(), 14), { duration: 0.8 });
    render();
  }

  // ---------------------------------------------------------- header ---
  function renderHeader(s) {
    const badge = $("source-badge"), text = $("source-text");
    const via = s.via || {};
    const fresh = (k) => via[k] != null && via[k] < 15;
    if (fresh("kafka") || fresh("https")) {
      badge.className = "badge badge-live";
      const paths = [fresh("kafka") && "Kafka topics", fresh("https") && "HTTPS connector"].filter(Boolean).join(" + ");
      text.textContent = `LIVE · Condense → ${paths}`;
    } else if (fresh("local")) {
      badge.className = "badge badge-local";
      text.textContent = "LOCAL SIMULATION · not Condense (dev mode)";
    } else {
      badge.className = "badge badge-wait";
      text.textContent = s.source_mode === "kafka" ? "Waiting for Condense pipeline…" : "Waiting for data…";
    }
    $("rate").textContent = `${s.msgs_per_sec.toFixed(1)} msg/s`;
    $("latency").textContent = s.latency_ms_p50 != null ? `${s.latency_ms_p50} ms (p50)` : "–";
    $("clock").textContent = new Date().toLocaleTimeString("en-IN", { hour12: false });
  }

  // ------------------------------------------------------------ KPIs ---
  function renderKpis(k) {
    const c = k.status_counts;
    $("k-online").textContent = `${k.online}/${k.vehicles}`;
    $("k-status").textContent = [["MOVING", "moving"], ["IDLE", "idle"], ["STOPPED", "stopped"], ["OFFLINE", "offline"]]
      .filter(([st]) => c[st]).map(([st, w]) => `${c[st]} ${w}`).join(" · ") || "–";
    const total = Math.max(1, k.vehicles);
    $("k-statusbar").innerHTML = ["MOVING", "IDLE", "STOPPED", "OFFLINE"]
      .map((st) => `<span style="width:${(100 * c[st]) / total}%;background:${STATUS_COLOR[st]}"></span>`).join("");
    $("k-util").textContent = k.utilization_pct != null ? `${k.utilization_pct}%` : "–";
    $("k-idle").textContent = inr(k.idle_cost_inr, 2);
    $("k-idle-sub").textContent = `${k.idle_fuel_l.toFixed(k.idle_fuel_l < 10 ? 2 : 1)} L · ≈ ${inr(k.idle_cost_month_inr)}/mo projected`;
    $("k-idle-sub").title = `Projection: idle cost per vehicle-hour × ${k.vehicles} vehicles × ${k.assumptions.shift_hours_per_day} h/day × ${k.assumptions.work_days_per_month} days. Diesel ₹${k.assumptions.diesel_inr_per_l}/L, idle burn ${k.assumptions.idle_l_per_h} L/h.`;
    $("k-ontime").textContent = k.on_time_pct != null ? `${k.on_time_pct}%` : "–";
    $("k-ontime-sub").textContent = k.enroute ? `${k.late_count} of ${k.enroute} trips at risk of delay` : "no trips en route";
    const sc = $("k-score");
    sc.textContent = k.avg_driver_score ?? "–";
    sc.className = "kpi-value " + scoreClass(k.avg_driver_score);
    $("k-alerts").textContent = k.alerts_15m;
    $("k-alerts-sub").innerHTML = k.critical_15m ? `<span class="late">${k.critical_15m} critical</span>` : "none critical";
    $("k-dropped").textContent = Number(k.dropped_packets).toLocaleString("en-IN");
  }

  const scoreClass = (x) => (x == null ? "" : x >= 80 ? "score-good" : x >= 60 ? "score-mid" : "score-bad");

  // ------------------------------------------------------------ feed ---
  function passesFilter(e) {
    if (app.filter === "all") return true;
    if (app.filter === "ops") return OPS_EVENTS.has(e.event);
    return e.severity === app.filter;
  }

  function renderFeed(events) {
    const list = events.filter(passesFilter).slice(0, 60);
    if (!list.length) {
      $("feed").innerHTML = `<li class="empty">${events.length ? "No alerts match this filter" : "Waiting for events from the pipeline…"}</li>`;
    } else {
      $("feed").innerHTML = list.map((e) => {
        const isNew = !app.seen.has(e.id) && !app.firstSnapshot;
        const label = EVENT_LABEL[e.event] || e.event;
        const src = e.source === "condense-alert-utility"
          ? '<span class="ev-tag condense">Condense Alert</span>'
          : '<span class="ev-tag">Insights</span>';
        return `<li class="ev${isNew ? " new" : ""}" data-dev="${esc(e.device_id)}">
          <span class="ev-bar sev-${esc(e.severity)}"></span>
          <div><div class="ev-title">${esc(label)} ${src}${e.count > 1 ? `<span class="ev-count">×${e.count}</span>` : ""}</div>
          <div class="ev-msg">${esc(e.message)}</div></div>
          <div class="ev-meta">${hhmmss(e.received_at)}<br>${esc(e.vehicle_name || e.device_id)}</div></li>`;
      }).join("");
    }
    for (const e of events) {
      if (!app.seen.has(e.id)) {
        if (!app.firstSnapshot && TOAST_EVENTS.has(e.event)) toast(e);
        app.seen.add(e.id);
      }
    }
    app.firstSnapshot = false;
  }

  function toast(e) {
    const el = document.createElement("div");
    el.className = "toast";
    el.innerHTML = `<b>${esc(EVENT_LABEL[e.event] || e.event)} · ${esc(e.vehicle_name || "")}</b>${esc(e.message)}`;
    el.onclick = () => select(e.device_id, true);
    $("toasts").appendChild(el);
    setTimeout(() => el.remove(), 7000);
  }

  // ----------------------------------------------------------- table ---
  function etaCell(v) {
    if (v.status === "OFFLINE") return `<span class="muted">last seen ${mins(v.last_seen_s)} ago</span>`;
    if (v.trip_phase === "unloading") return `Unloading at ${esc(v.dest_name)}`;
    if (v.trip_phase === "at_depot") return `<span class="muted">At depot</span>`;
    if (!v.eta) return esc(v.dest_name || "–");
    const d = v.eta.delay_min;
    const tag = v.eta.on_time
      ? `<span class="ontime">on time</span>`
      : `<span class="late">+${Math.round(d)} min late</span>`;
    return `→ ${esc(v.dest_name)} · ${Math.round(v.eta.eta_min)} min · ${tag}`;
  }

  function renderTable(vehicles) {
    if (!vehicles.length) return;
    $("rows").innerHTML = vehicles.map((v) => {
      const fuel = Number(v.fuel_pct || 0);
      const fuelColor = fuel < 20 ? "#ef4444" : fuel < 35 ? "#f59e0b" : "#22c55e";
      return `<tr data-dev="${esc(v.device_id)}" class="${app.selected === v.device_id ? "sel" : ""}">
        <td><div class="v-name">${esc(v.vehicle_name)}</div><div class="v-reg">${esc(v.reg_no)}</div></td>
        <td>${esc(v.driver)}</td>
        <td><span class="pill st-${esc(v.status)}">${esc(v.status)}</span>${v.status === "IDLE" && v.status_duration_s > 60 ? ` <span class="muted">${mins(v.status_duration_s)}</span>` : ""}</td>
        <td class="num">${v.status === "OFFLINE" ? "–" : `${Math.round(v.speed_kmph || 0)} km/h`}</td>
        <td><span class="fuel"><span class="fuel-bar"><span style="width:${fuel}%;background:${fuelColor}"></span></span>${fuel.toFixed(0)}%</span></td>
        <td>${etaCell(v)}</td>
        <td class="num">${inr(v.idle_cost_inr, 2)}</td>
        <td class="num">${v.utilization_pct != null ? v.utilization_pct + "%" : "–"}</td>
        <td class="num ${scoreClass(v.driver_score)}">${v.driver_score ?? "–"}</td>
        <td class="num">${v.alerts || 0}</td></tr>`;
    }).join("");
  }

  // -------------------------------------------------- selected card ---
  function renderSelected() {
    const box = $("selected");
    const v = app.snap.vehicles.find((x) => x.device_id === app.selected);
    if (!v) { box.classList.add("hidden"); return; }
    box.classList.remove("hidden");
    const eta = v.eta
      ? `<div class="sel-eta">To <b>${esc(v.dest_name)}</b>: ${v.eta.remaining_km} km left, ETA ${Math.round(v.eta.eta_min)} min at ~${Math.round(v.eta.avg_kmph)} km/h ·
         ${v.eta.on_time ? '<span class="ontime">on time</span>' : `<span class="late">${Math.round(v.eta.delay_min)} min behind promise</span>`}</div>`
      : `<div class="sel-eta">${etaCell(v)}</div>`;
    box.innerHTML = `
      <div class="sel-head"><div><div class="sel-title">${esc(v.vehicle_name)} <span class="pill st-${esc(v.status)}">${esc(v.status)}</span></div>
      <div class="sel-sub">${esc(v.reg_no)} · ${esc(v.driver)}${v.zones.length ? " · in " + esc(v.zones.join(", ")) : ""}</div></div>
      <button class="sel-close" title="Close" aria-label="Close">×</button></div>
      <div class="sel-grid">
        <div><div class="sel-k">Speed</div><div class="sel-v">${Math.round(v.speed_kmph || 0)} km/h</div></div>
        <div><div class="sel-k">Fuel</div><div class="sel-v">${Number(v.fuel_pct || 0).toFixed(1)}%</div></div>
        <div><div class="sel-k">Driven</div><div class="sel-v">${Number(v.trip_km || 0).toFixed(1)} km</div></div>
        <div><div class="sel-k">Idle time</div><div class="sel-v">${mins(v.idle_s || 0)}</div></div>
        <div><div class="sel-k">Idle cost</div><div class="sel-v">${inr(v.idle_cost_inr, 2)}</div></div>
        <div><div class="sel-k">Driver score</div><div class="sel-v ${scoreClass(v.driver_score)}">${v.driver_score ?? "–"}</div></div>
        <div><div class="sel-k">Harsh brakes</div><div class="sel-v">${v.harsh_brakes ?? 0}</div></div>
        <div><div class="sel-k">Overspeed</div><div class="sel-v">${mins(v.overspeed_s || 0)}</div></div>
        <div><div class="sel-k">Violations</div><div class="sel-v">${v.violations ?? 0}</div></div>
      </div>${eta}`;
    box.querySelector(".sel-close").onclick = () => select(null, false);
  }

  // ---------------------------------------------------------- render ---
  function render() {
    const s = app.snap;
    if (!s) return;
    renderHeader(s);
    renderKpis(s.kpis);
    updateMarkers();
    updateSelectedOverlays();
    renderFeed(s.events);
    renderTable(s.vehicles);
    renderSelected();
  }

  // --------------------------------------------------------- wiring ----
  function bindUi() {
    $("rows").addEventListener("click", (ev) => {
      const tr = ev.target.closest("tr[data-dev]");
      if (tr) select(tr.dataset.dev, true);
    });
    $("feed").addEventListener("click", (ev) => {
      const li = ev.target.closest("li[data-dev]");
      if (li && app.markers[li.dataset.dev]) select(li.dataset.dev, true);
    });
    $("chips").addEventListener("click", (ev) => {
      const b = ev.target.closest("button[data-f]");
      if (!b) return;
      app.filter = b.dataset.f;
      document.querySelectorAll("#chips .chip").forEach((c) => c.classList.toggle("on", c === b));
      if (app.snap) renderFeed(app.snap.events);
    });
  }

  let ws = null, retry = 1000, pollTimer = null;
  function connect() {
    const proto = location.protocol === "https:" ? "wss" : "ws";
    ws = new WebSocket(`${proto}://${location.host}/ws`);
    ws.onopen = () => { retry = 1000; if (pollTimer) { clearInterval(pollTimer); pollTimer = null; } };
    ws.onmessage = (m) => {
      app.snap = JSON.parse(m.data);
      const want = new URLSearchParams(location.search).get("vehicle");  // e.g. ?vehicle=KA51MN3349
      if (want && !app.autoSelected && app.snap.vehicles.some((v) => v.device_id === want)) {
        app.autoSelected = true;
        select(want, true);
        return;
      }
      render();
    };
    ws.onclose = () => {
      if (!pollTimer) pollTimer = setInterval(poll, 2000);  // fall back to polling meanwhile
      setTimeout(connect, retry);
      retry = Math.min(retry * 2, 15000);
    };
    ws.onerror = () => ws.close();
  }
  async function poll() {
    try { app.snap = await (await fetch("/api/snapshot")).json(); render(); } catch (_) { /* offline */ }
  }
  setInterval(() => { if (ws && ws.readyState === 1) ws.send("ping"); }, 20000);

  async function start() {
    initMap();
    bindUi();
    app.config = await (await fetch("/api/config")).json();
    drawZones(app.config);
    connect();
  }
  start();
})();
