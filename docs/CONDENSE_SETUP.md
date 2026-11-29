# Deploying FleetPulse on Condense

Step-by-step guide to running the FleetPulse pipeline in your Configure 2026
Condense workspace. Steps were checked against Condense's own assistant
(Vapr AI), the Condense docs and Zeliot's official video guide (YouTube
playlist "Video Guide - Condense Core & Condense Console"). Expect about 60
minutes the first time.

> **Secrets rule:** never put passwords, tokens or the Kafka login in code, the
> README, the Dockerfile, Discord, screenshots or any AI tool (Vapr AI
> included). Put them only in Condense's **deployment ENV fields** (masked) and
> in your local `.env` file (git-ignored).

Throughout, **`<team>`** means your team prefix **exactly as the organizers
assigned it** (in your login email / Kafka portal). The cluster only lets you
create topics and consumer groups that start with it. Don't invent a
shortened one. Topic names can't contain spaces or `< >`.

---

## 0. Before you start

- [ ] Environment check passed (signed in, ran the sample pipeline, tested topic access).
- [ ] Your workspace role is **Admin or Maintainer**. Publishing and deploying custom apps need it.
- [ ] You know your exact team prefix. Try creating one topic in step 1; the portal rejects anything else.
- [ ] You've read the published usage limits (topics, partitions, throughput).

## 1. Create the Kafka topics

**Manage → Manage Kafka → Kafka topics → Create topic** for each: topic name,
replication factor (keep the default), 1–3 partitions, short retention (e.g. 1 day).
Leave "advanced configuration" off.

| Topic | Written by | Read by |
|---|---|---|
| `<team>.raw-telemetry` | Generator | Clean & Enrich |
| `<team>.vehicle-state` | Clean & Enrich | Alert ×2, Fleet Insights, Dashboard |
| `<team>.alerts` | Alert utilities | Dashboard |
| `<team>.fleet-events` | Fleet Insights | Split, Dashboard |
| `<team>.critical-events` | Split (profile "critical") | Notify adapter |
| `<team>.webhook-out` | Notify adapter | HTTPS output connector |
| `<team>.routine-events` | Split (profile "routine"), optional | (nobody) |

## 2. Save the Kafka connection (Broker Registry)

**Broker Registry → Add a connection**: bootstrap servers, security protocol,
SASL mechanism, username/password → **Test Connection** → **Save**.

Write down (privately) the **bootstrap servers**, **security protocol** (expect
`SASL_SSL`) and **SASL mechanism** (expect `SCRAM-SHA-512`; Condense Kafka
doesn't use PLAIN). Deployment forms are **not** pre-filled, so you'll
paste these into each custom block's ENV fields.

## 3. Create two applications (same repo)

One application publishes as **one** type, so the generator needs its own app.
Both transforms share the second app (deployed twice with different ENVs).

| Application name | Publish as | Used for |
|---|---|---|
| `fleetpulse-generator` | **Input Connector** | Block 1 |
| `fleetpulse-transform` | **Transform** | Blocks 2, 5 and 7 (enrich, insights, notify) |

For each:

1. **Pipelines → Applications → Create Application → GitHub** →
   repository `snsharma0714/fleetpulse`, branch `main`.
2. Name as above (lowercase only), type as above, Expiry (days the app may stay
   undeployed; default 3), Version (`v1`), About → **Develop Application**.
3. **Declare the ENVs (important).** In the IDE's **CONFIGURED ENVs** panel,
   add one entry per variable below (**+** → ENV name, title/label, type,
   placeholder, description → Save; click an entry to mark it required).
   The deployment form shows **only the ENVs declared here**. If they're
   missing, there's nowhere to type the Kafka settings and the block crash-loops.
   Here you only declare *names*. Values, including the password, are typed
   later in each block's deployment form. Leave the built-in `title` ENV as it is.
4. **Build Application** → Docker image name (`fleetpulse-generator` /
   `fleetpulse-transform`), tag `v1` → watch the build logs until it succeeds.
5. **Publish Application** → About, Docker image (same name), Version (`v1`),
   **Publish as** = type above → Publish.

**ENVs to declare.** The ENV name must match exactly. Type is String unless
the dropdown offers something better: a password/secret type for the
password, a topic picker for topics.

| ENV name | Label | Required | Placeholder | Generator app | Transform app |
|---|---|---|---|---|---|
| `APP_ROLE` | Role | yes | `generator` / `enrich` / `insights` / `notify` | ✓ | ✓ |
| `TEAM_PREFIX` | Team prefix | yes | your assigned prefix | ✓ | ✓ |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka bootstrap servers | yes | `host:port` | ✓ | ✓ |
| `KAFKA_SASL_USERNAME` | Kafka username | yes | | ✓ | ✓ |
| `KAFKA_SASL_PASSWORD` | Kafka password | yes | | ✓ | ✓ |
| `KAFKA_SASL_MECHANISM` | SASL mechanism | no | `SCRAM-SHA-512` | ✓ | ✓ |
| `KAFKA_SECURITY_PROTOCOL` | Security protocol | no | `SASL_SSL` | ✓ | ✓ |
| `OUTPUT_TOPIC` | Output topic | yes | `<team>.raw-telemetry` | ✓ | ✓ |
| `INPUT_TOPIC` | Input topic | yes | `<team>.vehicle-state` | | ✓ |
| `KAFKA_GROUP_ID` | Consumer group | yes | `<team>.cg-enrich` | | ✓ |
| `WEBHOOK_STYLE` | Webhook style (notify) | no | `discord` | | ✓ |
| `NOTIFY_SEVERITIES` | Notify severities (notify) | no | `critical` | | ✓ |

Blank optional fields fall back to the defaults in the code.

> **Changing ENVs later costs a rebuild.** Edit the application → new
> Version (`v2`) → Develop Application → change ENVs → Build (tag `v2`) →
> Publish. So declare them all before the first build.

> After any "Commit" from the Condense IDE, check GitHub that no `.env` or
> config file with secrets appeared. The repo is public.

## 4. Deploy the pipeline (8 blocks, limit 10)

**Common ENVs for every custom block** (blocks 1, 2, 5, 7):

```
TEAM_PREFIX             = <team>
KAFKA_BOOTSTRAP_SERVERS = <from Broker Registry>
KAFKA_SASL_USERNAME     = <kafka user>
KAFKA_SASL_PASSWORD     = <kafka password>        (mark secret)
KAFKA_SASL_MECHANISM    = SCRAM-SHA-512           (or what Broker Registry shows)
KAFKA_SECURITY_PROTOCOL = SASL_SSL
```

`PORT` isn't needed (the health endpoint is optional). Fill the built-in
`title` with the block name (e.g. `Clean & Enrich`). Resource allocation can be
left to Condense.

Where published apps appear: input connectors under **Pipelines → Connectors**
(filter **Custom**), transforms under **Pipelines → Transforms** (filter
**Custom**). You can also use the **+** button on the pipeline canvas →
Add connector / Add transform.

> The block's detail panel on the pipeline canvas can **reveal ENV values,
> including the password**. Never screenshot or record that panel with the
> password visible.

### Block 1: Generator (custom input connector)
**Pipelines → Connectors → Custom → `fleetpulse-generator`** → ENVs: common +
```
APP_ROLE=generator
OUTPUT_TOPIC=<team>.raw-telemetry
```
**Deploy.** Check: the Messages viewer on `<team>.raw-telemetry` shows about 12 msg/s.

### Block 2: Clean & Enrich (custom transform)
**Pipeline editor → Add Transform → Custom → `fleetpulse-transform`** → ENVs: common +
```
APP_ROLE=enrich
INPUT_TOPIC=<team>.raw-telemetry
OUTPUT_TOPIC=<team>.vehicle-state
KAFKA_GROUP_ID=<team>.cg-enrich
```
**Deploy.** Check: `vehicle-state` messages contain `"type":"vehicle_state"`, `status`, `idle_cost_inr`.

### Block 3: Alert utility, Overspeed
Deploy this once Block 2 is running, so the utility can **read the JSON from
the topic** and fill in the field names and types.
**Pipelines → Transforms → Alert** → read JSON from topic `<team>.vehicle-state`
(or paste one `vehicle-state` message) → Utility Name `Overspeed`, input
`<team>.vehicle-state`, output `<team>.alerts`, Group By `device_id`, rule
`speed_kmph` (Float) **>** `60`, Duration **10 s** → Deploy.

### Block 4: Alert utility, Long idle
Same, with Utility Name `Long idle`, rule `status` (String) **=** `IDLE`, Duration **120 s**, output `<team>.alerts`.

→ Then **subscribe to `<team>.alerts`** and copy one message (it has no secrets).
The Alert output format isn't documented. Send it to whoever maintains
the dashboard code so the parser can match it exactly (it already handles common shapes).

### Block 5: Fleet Insights (custom transform)
Same app `fleetpulse-transform`, second block → ENVs: common +
```
APP_ROLE=insights
INPUT_TOPIC=<team>.vehicle-state
OUTPUT_TOPIC=<team>.fleet-events
KAFKA_GROUP_ID=<team>.cg-insights
```

### Block 6: Split utility
**Pipelines → Transforms → Split** → read JSON from topic `<team>.fleet-events`
(or paste a sample event, see below) → check the detected key types →
- Utility name `Severity router`, input `<team>.fleet-events`
- **Primary output topic** `<team>.critical-events`, **secondary output topic** `<team>.routine-events`
- **Build a rule:** `severity` (String) **equals** `critical`. Matches go to primary, the rest to secondary.
- **Primary / secondary custom JSON:** the video doesn't explain this field.
  Before deploying, ask Vapr AI whether it replaces the message body and how
  to pass the original event through unchanged. Then click **Validate JSON** for both → **Deploy utility**.
- *If your form shows **profiles** instead (newer UI):* profile **critical** →
  `<team>.critical-events`, rule `severity` = `critical`. Optional profile
  **routine** → `<team>.routine-events`. Strategy **First Match Only**, critical first.

Check it: click the Split block on the canvas → **Logs** → set an interval →
play. Critical events should go to the primary topic. If `critical-events`
doesn't contain the original event, the notify adapter still accepts wrapped
messages and `{"content": "..."}` custom JSON. If that fails too, point Block 7
at `<team>.fleet-events` instead. It forwards only `critical` events by itself.

Sample event for pasting:
```json
{"type":"event","event":"FUEL_THEFT_SUSPECTED","severity":"critical","device_id":"KA51MN3349","vehicle_name":"Truck 06","driver":"Ravi Kumar","ts":1764400095000,"lat":13.029759,"lon":77.538624,"message":"Truck 06: fuel fell 6.3% while parked (engine off)","details":{"drop_pct":6.3,"litres":10.1},"source":"fleet-insights","t_insight":1764400094000,"content":"[CRITICAL] Fuel Theft Suspected | Truck 06: fuel fell 6.3% while parked (engine off)","text":"[CRITICAL] Fuel Theft Suspected | Truck 06: fuel fell 6.3% while parked (engine off)"}
```

### Block 7: Notify adapter (custom transform)
Reshapes critical events into the body Discord or Slack expects (the HTTPS
connector doesn't reshape payloads). Same app `fleetpulse-transform` → ENVs: common +
```
APP_ROLE=notify
INPUT_TOPIC=<team>.critical-events
OUTPUT_TOPIC=<team>.webhook-out
KAFKA_GROUP_ID=<team>.cg-notify
WEBHOOK_STYLE=discord          (or slack)
NOTIFY_SEVERITIES=critical     (optional; e.g. critical,high or all)
```
Output messages look like `{"content":"[CRITICAL] Fuel Theft Suspected | Truck 06: …","username":"FleetPulse"}`.

### Block 8: HTTPS output connector
**First test with a request inspector:** create a free URL at webhook.site and use it as the endpoint below.
Check the exact body Condense sends (raw message, array, or wrapped).

**Connectors → Create Connector → HTTP/HTTPS Output** →
- Input Kafka Topic `<team>.webhook-out`, Message Format **JSON**, consumer group `<team>.cg-webhook` (if shown)
- Endpoint URL: webhook.site URL for testing, then your Discord webhook
  (Discord server you admin → Channel settings → Integrations → Webhooks → New → Copy URL)
- HTTP Method **POST**, Content Type `application/json`, Auth **None**, SSL **One-Way SSL**
- **Batch Size 1**, Error Handling **Retry** → Deploy.

If webhook.site shows the body is **wrapped or batched** (e.g. `[{...}]` or
`{"value": {...}}`), Discord will reject it. Note the exact shape, and the
notify adapter can be adjusted, or the dashboard's `/ingest/events` endpoint can be used as the target instead.
Don't post into the hackathon's own Discord channels.

## 5. Run the dashboard

On your laptop:

```powershell
cd C:\Users\Visha\fleetpulse
.venv\Scripts\activate
copy .env.example .env
notepad .env        # TEAM_PREFIX, KAFKA_* (as in Broker Registry), DASHBOARD_SOURCE=kafka
python scripts\kafka_check.py
uvicorn dashboard.server:app --host 0.0.0.0 --port 8000
```

Open http://localhost:8000. The badge should turn green: **LIVE · Condense → Kafka topics**.
The dashboard uses consumer group `<team>.cg-dashboard`.

### Plan B: the Kafka cluster isn't reachable from your laptop
1. Expose the dashboard: `cloudflared tunnel --url http://localhost:8000` (prints an `https://…trycloudflare.com` URL),
   or deploy `Dockerfile.dashboard` to any host.
2. `.env`: `DASHBOARD_SOURCE=http`, `INGEST_TOKEN=<random string>`, then restart the dashboard.
3. Replace blocks 7–8 with HTTPS output connectors (stay at 10 or fewer blocks):
   - `<team>.vehicle-state` → `https://<url>/ingest/state?token=<token>`
   - `<team>.fleet-events` → `https://<url>/ingest/events?token=<token>`
   - `<team>.alerts` → `https://<url>/ingest/alerts?token=<token>`

   The dashboard accepts raw, batched (`[...]`) and wrapped (`{"value":…}`) bodies.

## 6. Verify end to end

Where to look:
- **Topic contents:** Manage → Manage Kafka → Kafka topics → topic → **Messages** → partition, offset, number of messages, format JSON → **Fetch messages**.
- **A block's output and errors:** click the block on the pipeline canvas → **Logs** (set an interval, press play). The card's status icon shows running vs. problem. The detail panel shows CPU and memory.
- **Consumer lag:** Manage Kafka → **Consumer groups** → your `<team>.cg-*` groups.
- **Cluster throughput (good for the video):** Monitor → **View dashboard** (Grafana. The login is shown on the page).

Checklist:
- [ ] Messages on `raw-telemetry`, `vehicle-state`, `alerts`, `fleet-events`, `critical-events`, `webhook-out`.
- [ ] Dashboard badge is green, throughput is about 12–30 msg/s, latency is shown.
- [ ] Within about 3 minutes of (re)starting the generator: Delivered (Truck 08), harsh braking (02/09),
      fuel theft (06), offline (12), no-entry zone (04), delay risk (07), and **Condense Alert** entries (overspeed / long idle).
- [ ] Critical alerts arrive at the webhook.
- [ ] Optional: on the pipeline page, add runtime alerts (Consumer Lag, CrashLoopBackOff) for the reading blocks.
- [ ] Screenshot the pipeline canvas with all blocks running, for the README and video.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Deployment form has no Kafka fields (only `title`) | The ENVs weren't declared in the IDE. Edit the application → new version → declare them (step 3) → Build → Publish. |
| Build fails on `pip install` | Check the build log. The image only needs `confluent-kafka` (wheels exist for `python:3.12-slim`). |
| Block restarts, log says "bootstrap servers not set" | `KAFKA_BOOTSTRAP_SERVERS` is missing from that block's ENVs. |
| `SASL authentication failed` | Mechanism or protocol mismatch. Use exactly what Broker Registry shows (`SCRAM-SHA-512` + `SASL_SSL` expected). |
| `TOPIC_AUTHORIZATION_FAILED` / `GROUP_AUTHORIZATION_FAILED` | Topic or group doesn't start with your assigned prefix. Fix `TEAM_PREFIX`, topics, `KAFKA_GROUP_ID`. |
| `UNKNOWN_TOPIC_OR_PART` | Create the topic (step 1). |
| No Condense Alert entries on the dashboard | Check the field names and types in the Alert rule match the `vehicle-state` JSON (`speed_kmph` Float, `status` String). |
| Dashboard says "Waiting for Condense pipeline…" | Check `.env`, run `scripts\kafka_check.py`, or use Plan B. |

Ask in `#condense-help` with your team ID, block name, the error text and the
time it happened. No passwords. You can also raise a ticket from the support
widget at the bottom right of Condense.

## Optional: the prebuilt Data Simulator

Condense also has a prebuilt **Data Simulator** input connector (Telematics
type). We use our own generator because its scripted scenarios (fuel theft,
no-entry zone, traffic delay, tracker dropouts, bad packets) are what make
the downstream features visible. It's also a custom input connector running on
Condense, which counts towards "effective use of Condense".

## Judge access

In the submission form (never in this repo): a link to the running pipeline,
or instructions on which workspace and pipeline to open and whom to contact for
temporary viewer access. Keep the pipeline and dashboard running until judging
ends if you can.
