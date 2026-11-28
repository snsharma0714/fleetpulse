# FleetPulse: project write-up

**Configure 2026 · Track: Fleet management and tracking**

## Problem

A delivery fleet manager in Bengaluru runs a dozen trucks from one depot to
stores across the city. The losses that matter happen silently, in the
moment, and are discovered hours later:

- engines left running at signals and while unloading burn diesel for nothing;
- late deliveries are found out about when the customer calls;
- fuel is siphoned while a truck is parked;
- trucks cut through restricted city zones, risking fines;
- speeding and harsh braking go unnoticed until something breaks;
- trackers go dark, and nobody notices.

A map of GPS dots doesn't solve any of this. The manager needs the data
**turned into decisions while there is still time to act.**

## Solution

FleetPulse is a real-time streaming pipeline on Condense plus a live control
room dashboard:

1. **Ingest:** a custom Condense input connector streams GPS/CAN-style
   telematics for 12 trucks (one packet per truck per second) on real Bengaluru roads.
2. **Clean & Enrich (custom transform):** drops bad packets (no GPS fix, out
   of region, impossible speed, GPS jumps, duplicates, out-of-order), joins the
   vehicle registry, classifies each truck as moving, idling or stopped, keeps
   running totals, and computes **idle fuel and rupee cost live**.
3. **Duration alerts (prebuilt Condense Alert utility):** overspeed for 10
   seconds, idle for 2 minutes, configured with no code.
4. **Fleet Insights (custom transform):** geofences and delivery
   arrival, **no-entry zone violations**, **fuel-theft detection**, harsh
   braking, **ETA vs promised time with early delay warnings**, a transparent
   driver score, and offline detection.
5. **Routing (prebuilt Split utility, a small notify adapter, and the HTTPS
   output connector):** critical events go straight to the manager's Discord or Slack.
6. **Dashboard:** live map with real roads, status-coloured trucks and trails,
   KPI tiles (utilisation, on-time %, idle ₹ with a monthly projection, driver
   score), a live alert feed, and a fleet table with ETA and delay for every
   trip.

## How we used Condense

Condense is the backbone, not a side component. Ingestion (custom input
connector), all processing (two custom transforms built from our GitHub repo in
the Condense IDE), rule-based alerting (Alert utility), routing (Split
utility) and delivery to the outside world (HTTPS connector) all run as blocks
in one Condense pipeline. Kafka topics on the Condense-managed cluster carry
every hand-off. We combined our own code with Condense's prebuilt blocks where
each fits best: duration rules in the Alert utility, stateful logic in code.

## Tech stack

Python 3.12, confluent-kafka (librdkafka), Docker (one image, three roles via
`APP_ROLE`), Condense IDE / custom transforms / Alert, Split and HTTPS
blocks. Dashboard: FastAPI, WebSocket, Leaflet, OpenStreetMap. Road geometry
from OSRM. Tests: pytest (21 tests, including an end-to-end scenario run).

## Challenges

- **GPS noise vs. distance.** Summing noisy GPS points over-counted distance
  for slow trucks by about 80%, which broke the ETA. We switched to the device
  odometer (as real telematics systems do), with speed integration as a fallback.
- **Geofence flapping.** A road running along a zone edge produced repeated
  enter/exit alerts. We added exit hysteresis (75 m buffer).
- **ETA stability.** Predicting from a single speed reading made a truck
  leaving the depot look 80 minutes late. We now use average speed over the
  last 10 minutes of the trip, blended with a prior.
- **Replays.** Restarting the generator looked like a GPS jump and would have
  silenced trucks permanently. The cleaner now re-anchors after consistent fixes.
- **Unknown output formats.** The Alert utility's message shape isn't
  documented, so the dashboard normalises alerts defensively and folds repeats.
- **Shared cluster.** Every Kafka loop reconnects with exponential backoff,
  and all resources use the team prefix.

## Limitations

Synthetic vehicles and behaviour (real roads). ETA ignores live traffic. Fuel
theft and driver score are rules, not trained models. Per-vehicle state is in
memory, so it resets on restart. No shift/day boundaries, single depot, no
dashboard login.

## Next steps

Traffic-aware ETA from historical segment speeds; persist events through a
Condense database connector for daily reports and driver coaching; push reroute
suggestions to a driver app; extend to EV fleets (state of charge, charging
plans) on the same pipeline.
