# Deploying FleetPulse on Condense

Step-by-step guide to running the FleetPulse pipeline in your Configure 2026
Condense workspace. Steps were checked against Condense's own assistant
(Vapr AI) and the Condense docs. Expect about 60 minutes the first time.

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

**Kafka → Topics → Create Topic** for each (1–3 partitions, short retention like 24 h):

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

1. **Applications → Create Application → Version Control → GitHub** →
   repository `snsharma0714/fleetpulse`, branch `main`.
2. Name as above (lowercase only), **Publish as a custom** = type above, then Expiry, Version (`v1`), About → **Develop Application**.
3. In the IDE: **Build Application** → Docker image name (`fleetpulse-generator` / `fleetpulse-transform`), tag `v1` → watch **Build Logs** until it's green.
4. **Publish Application** → confirm the type and version → Publish.

> **Don't put the Kafka password in the IDE's application ENVs panel if
> committing there writes to the GitHub repo.** Use the per-block deployment
> ENV fields (step 4) for secrets. After any "Commit" from the Condense IDE,
> check GitHub that no `.env` or config file with secrets appeared. The repo
> becomes public.

> Drafts with no activity for 3 hours are deleted. Publish promptly.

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

`PORT` isn't needed (the health endpoint is optional).

### Block 1: Generator (custom input connector)
**Connectors → Custom → `fleetpulse-generator` → role Input** → ENVs: common +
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
**Add Transform → Utilities → Alerts** → Utility Name `Overspeed`, source
`<team>.vehicle-state`, output `<team>.alerts`, Group By `device_id`, rule
`speed_kmph` (Float) **>** `60`, Duration **10 s** → Save & Deploy.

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
**Add Transform → Utilities → Split** → source `<team>.fleet-events` (let it
detect the schema, or upload a sample `fleet-events` JSON) →
- Profile **critical** → destination `<team>.critical-events` → rule `severity` (String) = `critical`
- Profile **routine** (optional, only if the form requires a second profile) → destination
  `<team>.routine-events` → rule `severity` (String) **matches** `.*`
- Strategy: **First Match Only**, with *critical* listed first → check the rule preview → Deploy.

### Block 7: Notify adapter (custom transform)
Reshapes critical events into the body Discord or Slack expects (the HTTPS
connector doesn't reshape payloads). Same app `fleetpulse-transform` → ENVs: common +
```
APP_ROLE=notify
INPUT_TOPIC=<team>.critical-events
OUTPUT_TOPIC=<team>.webhook-out
KAFKA_GROUP_ID=<team>.cg-notify
WEBHOOK_STYLE=discord          (or slack)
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
| Build fails on `pip install` | Check the build log. The image only needs `confluent-kafka` (wheels exist for `python:3.12-slim`). |
| Block restarts, log says "bootstrap servers not set" | `KAFKA_BOOTSTRAP_SERVERS` is missing from that block's ENVs. |
| `SASL authentication failed` | Mechanism or protocol mismatch. Use exactly what Broker Registry shows (`SCRAM-SHA-512` + `SASL_SSL` expected). |
| `TOPIC_AUTHORIZATION_FAILED` / `GROUP_AUTHORIZATION_FAILED` | Topic or group doesn't start with your assigned prefix. Fix `TEAM_PREFIX`, topics, `KAFKA_GROUP_ID`. |
| `UNKNOWN_TOPIC_OR_PART` | Create the topic (step 1). |
| No Condense Alert entries on the dashboard | Check the field names and types in the Alert rule match the `vehicle-state` JSON (`speed_kmph` Float, `status` String). |
| Dashboard says "Waiting for Condense pipeline…" | Check `.env`, run `scripts\kafka_check.py`, or use Plan B. |

Ask in `#condense-help` with your team ID, block name, the error text and the time it happened. No passwords.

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
