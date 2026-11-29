# FleetPulse: real-time fleet tracking and management on Condense

FleetPulse gives a city delivery fleet manager a live control room: where
every truck is, which ones are wasting fuel idling, which deliveries will be
late, who is driving dangerously, and when something suspicious happens (fuel
theft, a truck entering a no-entry zone, a tracker going dark). All of it is
computed as a **real-time streaming pipeline on Condense**.

Built for **Configure 2026** (Condense × Bosch Mobility Platforms & Solutions),
track: *Fleet management and tracking*.

![FleetPulse dashboard](docs/dashboard.png)
<sub>Screenshot taken in local development mode (badge reads "LOCAL SIMULATION"). Running on Condense, the badge reads "LIVE · Condense → Kafka topics".</sub>

---

## The problem

**Target user:** the operations manager of a mid-size delivery fleet in
Bengaluru (here: 12 light trucks running from a Peenya depot to stores and hubs
across the city).

Today that manager gets GPS dots on a map and finds out about problems hours
later from reports or angry customers. The things that actually cost money are
invisible in real time:

| Pain | Cost | What FleetPulse does, live |
|---|---|---|
| Engines left running at stops and while unloading | Diesel burned for nothing | Idle time and **idle cost in ₹** per truck and for the fleet, with a monthly projection |
| Late deliveries discovered after the fact | Missed delivery windows, unhappy customers | **ETA vs promised time** for every trip, and a **delay-risk alert** while there is still time to act |
| Fuel siphoning at stops | Direct loss, often unnoticed | **Fuel-theft detection**: sharp fuel drop while parked |
| Trucks entering restricted city zones | Fines, safety | **No-entry zone violation** alert (CBD heavy-vehicle zone) |
| Speeding and harsh braking | Accidents, wear | **Overspeed** and **harsh-braking** alerts, plus a **driver score** |
| Trackers going silent | Blind spots, possible tampering | **Device offline** detection |

## Architecture

![Architecture](docs/architecture.png)

Everything inside the dashed box runs on Condense. Our code is one Docker
image; each custom block selects its job with `APP_ROLE`:

| # | Condense block | Type | Input topic → output topic | What it does |
|---|---|---|---|---|
| 1 | **FleetPulse Generator** | Custom input connector (our code) | → `<team>.raw-telemetry` | 12 synthetic trucks on real Bengaluru roads, 1 packet/s each (GPS + CAN-style fields), including deliberately bad packets |
| 2 | **Clean & Enrich** | Custom transform (our code) | `raw-telemetry` → `vehicle-state` | Drops no-fix / out-of-region / impossible / duplicate / out-of-order packets; joins the vehicle registry; classifies MOVING / IDLE / STOPPED; running totals; utilisation; **idle litres and ₹**; acceleration |
| 3 | **Alert utility: Overspeed** | Prebuilt Condense utility | `vehicle-state` → `alerts` | `speed_kmph > 60` for 10 s, grouped by `device_id` |
| 4 | **Alert utility: Long idle** | Prebuilt Condense utility | `vehicle-state` → `alerts` | `status = IDLE` for 120 s, grouped by `device_id` |
| 5 | **Fleet Insights** | Custom transform (our code) | `vehicle-state` → `fleet-events` | Geofences and deliveries, no-entry zone, fuel theft, harsh braking, ETA and delay risk, driver score, offline detection |
| 6 | **Split utility** | Prebuilt Condense utility | `fleet-events` → `critical-events` | Routes `severity = critical` events (profile-based routing) |
| 7 | **Notify adapter** | Custom transform (our code) | `critical-events` → `webhook-out` | Reshapes each critical event into the exact Discord (`{"content"}`) or Slack (`{"text"}`) webhook body |
| 8 | **HTTPS output connector** | Prebuilt Condense connector | `webhook-out` → webhook | POSTs critical alerts to the fleet manager's Discord / Slack |

That is 8 blocks, within the 10-connector limit. Two Condense applications are
built from this repo: `fleetpulse-generator` (published as an Input Connector)
and `fleetpulse-transform` (published as a Transform, deployed three times with
different `APP_ROLE`s). The **dashboard** (FastAPI +
WebSocket + Leaflet) runs outside Condense. It consumes `vehicle-state`,
`fleet-events` and `alerts` from the Condense-managed Kafka cluster and pushes
a snapshot to browsers every second. It can also receive data from Condense
HTTPS output connectors at `POST /ingest/{state|events|alerts}`.

### How Condense is used

- **Ingestion:** our generator is published from the Condense IDE as a custom
  *input connector*, so data enters the pipeline inside Condense.
- **Processing and transformation:** two custom transforms (Python, built
  from this GitHub repo in the Condense IDE, published to the workspace
  catalogue) do the stateful stream processing.
- **Prebuilt utilities:** Condense's Alert utility handles duration rules
  ("over 60 km/h *for 10 s*", "idle *for 2 min*") without code. The Split
  utility routes critical events.
- **Routing out:** a Condense HTTPS output connector delivers critical alerts to
  an external webhook. Kafka topics on the shared Condense cluster carry every
  hand-off.
- **Real time:** every packet flows through in well under a second. The
  dashboard shows live throughput and end-to-end latency (generator timestamp
  → dashboard).

Full click-by-click setup: **[docs/CONDENSE_SETUP.md](docs/CONDENSE_SETUP.md)**.

### Message formats

All messages are flat JSON (so Condense utilities can filter on fields).

<details><summary><code>raw-telemetry</code> (generator)</summary>

```json
{"schema":"fleetpulse.telemetry.v1","device_id":"KA51MN3349","seq":412,"ts":1795876969000,
 "lat":13.02131,"lon":77.55012,"speed_kmph":31.4,"heading":122.5,"ignition":true,
 "fuel_pct":61.32,"odometer_km":45210.551,"engine_rpm":1630,"battery_v":13.82,
 "trip_id":"KA51MN3349-T001","route_id":"jayanagar","trip_dir":"outbound",
 "trip_phase":"enroute","dest_name":"Jayanagar Store","promised_arrival_ts":1795879012000}
```
</details>

<details><summary><code>vehicle-state</code> (Clean &amp; Enrich)</summary>

```json
{"type":"vehicle_state","device_id":"KA51MN3349","vehicle_name":"Truck 06","reg_no":"KA-51-MN-3349",
 "driver":"Ravi Kumar","ts":1795876969000,"lat":13.02131,"lon":77.55012,"speed_kmph":31.4,
 "ignition":true,"fuel_pct":61.32,"status":"MOVING","status_duration_s":42.0,"accel_mps2":0.31,
 "trip_km":2.6,"moving_s":580,"idle_s":19,"stopped_s":70,"utilization_pct":86.7,
 "idle_fuel_l":0.0095,"idle_cost_inr":0.85,"dropped_packets":9, "...trip fields": "..."}
```
</details>

<details><summary><code>fleet-events</code> (Fleet Insights)</summary>

```json
{"type":"event","event":"FUEL_THEFT_SUSPECTED","severity":"critical","device_id":"KA51MN3349",
 "vehicle_name":"Truck 06","message":"Truck 06: fuel fell 6.3% while parked (engine off)",
 "details":{"drop_pct":6.3,"litres":10.1},"content":"[CRITICAL] Fuel Theft Suspected | ..."}
{"type":"vehicle_insight","device_id":"KA51MN3349","driver_score":94,"harsh_brakes":0,
 "overspeed_s":0,"violations":0,"zones":[],"eta":{"remaining_km":14.58,"eta_min":34.0,
 "delay_min":-3.1,"on_time":true,"avg_kmph":25.7}}
```
</details>

Event types: `RESTRICTED_ZONE_ENTRY/EXIT`, `FUEL_THEFT_SUSPECTED`,
`DELAY_RISK`, `DELAY_WORSENING`, `HARSH_BRAKING`, `DELIVERY_ARRIVED`,
`GEOFENCE_ENTER/EXIT`, `DEVICE_OFFLINE/ONLINE` (plus `OVERSPEED` and `LONG_IDLE`
from the Alert utility).

## The data generator (all synthetic)

`fleetpulse/generator.py` simulates 12 trucks driving **real road geometry**
(depot → hub routes from OpenStreetMap via OSRM, saved in `data/routes.json`
by `scripts/fetch_routes.py`). Speeds, signal stops, deliveries, fuel burn and
odometer follow simple physics. About 1.5% of packets have no GPS fix and about
1% are duplicates, so the cleaning stage has real work to do.

Each truck has a behaviour profile so the demo shows everything within about 3 minutes:

| Truck | Profile | What you'll see (approx. time after start) |
|---|---|---|
| 08 | normal, close to its hub | **Delivered** on time (~45 s) |
| 02, 09 | aggressive | **Harsh braking** (~50 s), **overspeed** alerts |
| 06 | fuel theft | Parks, fuel siphoned → **Fuel theft suspected** (~95 s) |
| 12 | tracker glitch | **Device offline** (~100 s), back online ~75 s later |
| 05 | starts at depot | **Left geofence** Peenya DC (~105 s) |
| 04 | violator | Shortcut through CBD → **No-entry zone violation** (~150 s) |
| 07 | stuck in traffic | **Delay risk**, then **delay getting worse** |
| 03, 10 | idlers | **Long idle** alerts, highest idle cost |
| 01, 05, 11 | normal | Baseline |

Deterministic with `SIM_SEED`. `SIM_SPEEDUP` > 1 fast-forwards (for testing).

## Run it

### On Condense (the real thing)

Follow **[docs/CONDENSE_SETUP.md](docs/CONDENSE_SETUP.md)**. In short:
1. Create the topics `<team>.raw-telemetry`, `vehicle-state`, `alerts`,
   `fleet-events`, `critical-events` and `webhook-out` in the Kafka portal, and
   save the Kafka connection in **Broker Registry**.
2. In the Condense IDE, create two applications from this repo, then **Build**
   and **Publish** them: `fleetpulse-generator` (Input Connector) and
   `fleetpulse-transform` (Transform).
3. Deploy the 8 blocks in the order of the table above, setting `APP_ROLE`,
   topics, consumer group and the Kafka settings on each custom block.
4. Run the dashboard (below) with `DASHBOARD_SOURCE=kafka`.

### Dashboard

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
pip install -r requirements-dashboard.txt
cp .env.example .env        # fill in TEAM_PREFIX and the Kafka settings (never commit .env)
python scripts/kafka_check.py              # optional: verify connection and topics
uvicorn dashboard.server:app --host 0.0.0.0 --port 8000
# open http://localhost:8000   (add ?vehicle=KA51MN3349 to follow a truck)
```

The dashboard can also be deployed as a container (`Dockerfile.dashboard`).

### Local development mode (no Kafka, not Condense)

For working on the UI or the processing logic without the cluster:

```bash
DASHBOARD_SOURCE=local uvicorn dashboard.server:app --port 8000
```

This runs generator → enrich → insights **in one process** (same code, no
Kafka). The UI shows an amber **"LOCAL SIMULATION · not Condense"** badge so
it can never be mistaken for the real pipeline.

### Tests

```bash
pip install -r requirements-dev.txt
pytest -q          # 22 tests: geo, cleaning, idle cost, geofence hysteresis,
                   # fuel theft, harsh braking, offline, end-to-end scenarios, ingest API
```

## Configuration

Set in `.env` locally or in each Condense block's ENV panel. No secrets are
committed. See `.env.example`.

| Variable | Default | Used by | Meaning |
|---|---|---|---|
| `APP_ROLE` | `enrich` | Condense apps | `generator`, `enrich`, `insights` or `notify` |
| `TEAM_PREFIX` | `fleetpulse` | all | Prefix for topics and consumer groups (cluster ACL) |
| `KAFKA_BOOTSTRAP_SERVERS` | (none) | all | Condense Kafka broker list |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | (none) | all | Kafka credentials (secret) |
| `KAFKA_SASL_MECHANISM` | `SCRAM-SHA-512` | all | As shown in Condense Broker Registry (`SCRAM-SHA-512` for Condense Kafka) |
| `KAFKA_SECURITY_PROTOCOL` | `SASL_SSL` if a username is set | all | `SASL_SSL`, `SASL_PLAINTEXT`, `PLAINTEXT` |
| `KAFKA_EXTRA_CONFIG` | (none) | all | Extra librdkafka settings as JSON |
| `INPUT_TOPIC` / `OUTPUT_TOPIC` | derived from prefix | Condense apps | Override topic names |
| `KAFKA_GROUP_ID` | `<team>.cg-<role>` | transforms | Consumer group |
| `KAFKA_AUTO_OFFSET_RESET` | `latest` | consumers | Where a new group starts |
| `EMIT_INTERVAL_S` | `1` | generator | Seconds between packets per truck |
| `SIM_SEED` / `SIM_SPEEDUP` | `42` / `1` | generator | Reproducibility / fast-forward |
| `SPEED_LIMIT_KMPH` | `60` | enrich, insights, dashboard | City speed limit for trucks |
| `IDLE_FUEL_LPH` / `DIESEL_PRICE_INR` | `1.8` / `90` | enrich | Idle burn rate and diesel price |
| `HARSH_BRAKE_MPS2` | `-3.5` | insights | Harsh braking threshold |
| `FUEL_DROP_PCT` / `FUEL_WINDOW_S` | `6` / `180` | insights | Fuel-theft rule |
| `DELAY_THRESHOLD_MIN` | `5` | insights | Minutes late before `DELAY_RISK` |
| `OFFLINE_AFTER_S` | `45` | insights, dashboard | Silence before `DEVICE_OFFLINE` |
| `BUILTIN_DURATION_ALERTS` | `false` | insights | Emit overspeed/long-idle from code instead of the Alert utility |
| `WEBHOOK_STYLE` | `discord` | notify | `discord`, `slack` or `generic` (pass-through) |
| `NOTIFY_SEVERITIES` | `critical` | notify | Severities to forward (`critical,high`, `all`). Lets notify read `fleet-events` directly if Split is not used |
| `PORT` | `8080` | Condense apps | Health endpoint (`GET /` → role and counters) |
| `DASHBOARD_SOURCE` | `kafka` | dashboard | `kafka`, `http` or `local` (dev) |
| `INGEST_TOKEN` | (none) | dashboard | Shared secret for `POST /ingest/...?token=` |
| `STATE_TOPIC` / `EVENTS_TOPIC` / `ALERTS_TOPIC` | derived | dashboard | Override topic names |

## Reproduce the demo

1. Deploy the pipeline on Condense (above). Confirm messages are arriving on
   `<team>.vehicle-state` in the Condense topic viewer.
2. Start the dashboard with `DASHBOARD_SOURCE=kafka` and open it. The badge
   turns green: **LIVE · Condense → Kafka topics**.
3. Restart the generator block to replay the scripted scenarios from the start
   (same `SIM_SEED`, same story). The timeline is in the table above.
4. The demo video script is in [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md).

## Judge access

See the "Judge access" section in [docs/CONDENSE_SETUP.md](docs/CONDENSE_SETUP.md).
Access details are shared privately through the submission form, never in this repo.

## Limitations (honest)

- **Synthetic data.** Trucks, drivers and behaviours are simulated. Road
  geometry is real (OpenStreetMap), but speeds don't follow live traffic.
- **Simple models.** ETA uses recent average speed along the remaining route,
  not a traffic-aware router. Fuel theft is a threshold rule. Driver score is a
  transparent penalty formula, not a trained model.
- **In-memory state.** Transforms keep per-vehicle state in memory, so a
  restart resets running totals. Production would use a compacted state topic
  or a store, and per-partition state for scaling out.
- **Alert utility output.** Its exact message format isn't documented, so the
  dashboard normalises it defensively (looks for `device_id`, `speed_kmph` and
  `status`, and folds repeats).
- **Day boundaries** (reset totals at shift start) and multi-depot fleets are
  not implemented.
- The dashboard is single-instance with no login. Fine for a demo, not for production.

## Next steps

- Traffic-aware ETA (historical speed profiles per road segment).
- Persist events to a database through a Condense output connector (MySQL /
  BigQuery) for daily reports and driver coaching.
- Two-way: push a reroute suggestion to the driver app when a delay risk appears.
- EV fleets: state of charge and charger planning on the same pipeline.

## Repository layout

```
fleetpulse/            pipeline code (runs on Condense)
  main.py              entry point, APP_ROLE dispatch, health endpoint
  generator.py         synthetic telematics (custom input connector)
  enrich.py            Transform 1: clean & enrich
  insights.py          Transform 2: fleet insights
  notify.py            optional adapter: critical events -> Discord/Slack webhook body
  kafka_io.py          resilient Kafka consume/produce loops (reconnect + backoff)
  config.py            env-var config with aliases, .env loader
  fleet_data.py        synthetic fleet, depot, hubs, geofences, routes
  geo.py               geo helpers
  local_pipeline.py    in-process pipeline for tests/dev (no Kafka)
dashboard/             FastAPI backend + static frontend (Leaflet)
data/routes.json       road geometry (OpenStreetMap via OSRM)
docs/                  architecture, Condense setup, demo script, write-up, declarations
scripts/               fetch_routes.py, kafka_check.py
tests/                 pytest suite
Dockerfile             pipeline image for Condense
Dockerfile.dashboard   dashboard image
```

## Declarations

Reused code and assets, licences, AI tools and outside help are listed in
**[docs/DECLARATIONS.md](docs/DECLARATIONS.md)**. In short: open-source
libraries only (Leaflet, FastAPI, Uvicorn, confluent-kafka), OpenStreetMap
data, and **AI-assisted development with Claude Code**. All backend and
pipeline code was written during the hackathon build window.

## License

[MIT](LICENSE)
