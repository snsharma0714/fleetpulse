# Deploying FleetPulse on Condense

Step-by-step guide to running the FleetPulse pipeline in your Configure 2026
Condense workspace. Expect about 45–60 minutes the first time.

> **Never paste passwords, tokens or the Kafka login into code, the README,
> Discord, screenshots or an AI tool.** Put them only in Condense's ENV panel
> (secrets are masked) and in your local `.env` file (git-ignored).

Throughout, replace **`<team>`** with your team prefix (sent with your login
details, e.g. `byte-runners`).

---

## 0. Before you start

- [ ] You passed the environment check (signed in, ran the sample pipeline, tested topic access).
- [ ] You have: the Condense workspace URL, the Kafka management portal login, your team prefix.
- [ ] Open the starter kit in `#hackathon-resources` on Discord and look at the **sample
      pipeline's custom transform**. Note which environment variables it reads
      for the Kafka broker, topics and credentials. FleetPulse already accepts the
      common names (see step 3). If the sample uses different ones, set ours explicitly.
- [ ] Check the published **usage limits** (topics, partitions, message size, throughput).

## 1. Create the Kafka topics

In the **Kafka management portal**, create (every name must start with your prefix):

| Topic | Written by | Read by |
|---|---|---|
| `<team>.raw-telemetry` | Generator | Clean & Enrich |
| `<team>.vehicle-state` | Clean & Enrich | Alert ×2, Fleet Insights, Dashboard |
| `<team>.alerts` | Alert utilities | Dashboard |
| `<team>.fleet-events` | Fleet Insights | Split, Dashboard |
| `<team>.critical-events` | Split (primary) | HTTPS connector |
| `<team>.routine-events` | Split (secondary) | (nobody, required by Split) |

Use 1–3 partitions and short retention (e.g. 24 h), within the published limits.
Volume is small: 12 trucks × 1 msg/s ≈ 12 msg/s raw, and messages are under 1 KB.

## 2. Build the image in the Condense IDE

1. Go to **Applications** and create a new application, e.g. `fleetpulse`.
2. Link the GitHub repository **`snsharma0714/fleetpulse`**, branch **`main`**.
   The repo can stay private while you build; authorise Condense's GitHub access.
3. The root `Dockerfile` is what Condense builds. It contains the generator and both transforms.
4. Click **Build**, with image name `fleetpulse` and tag `v1`. Wait for the build log to finish green.
5. **Publish**. You need the same image available as two kinds of block:
   - publish as **Custom Transform** (used twice: Clean & Enrich, Fleet Insights)
   - publish as **Input Connector** (Generator)

   If Condense allows only one publish type per application, create a second
   application (e.g. `fleetpulse-gen`) on the same repo and branch, build it,
   and publish that one as the Input Connector.
   Publishing needs the Maintainer/Admin role. The team leader usually has it.

> **Commit as you go.** Applications left in draft with no activity for more
> than 3 hours are deleted automatically.

## 3. Environment variables (set on every custom block)

| Variable | Generator | Clean & Enrich | Fleet Insights |
|---|---|---|---|
| `APP_ROLE` | `generator` | `enrich` | `insights` |
| `TEAM_PREFIX` | `<team>` | `<team>` | `<team>` |
| `OUTPUT_TOPIC` | `<team>.raw-telemetry` | `<team>.vehicle-state` | `<team>.fleet-events` |
| `INPUT_TOPIC` | (none) | `<team>.raw-telemetry` | `<team>.vehicle-state` |
| `KAFKA_GROUP_ID` | (none) | `<team>.cg-enrich` | `<team>.cg-insights` |

If Condense does **not** inject the Kafka connection automatically, also set
these on each block (mark the password as secret):

```
KAFKA_BOOTSTRAP_SERVERS = <broker host:port>
KAFKA_SASL_USERNAME     = <kafka user>
KAFKA_SASL_PASSWORD     = <kafka password>      (secret)
KAFKA_SASL_MECHANISM    = PLAIN | SCRAM-SHA-256 | SCRAM-SHA-512
KAFKA_SECURITY_PROTOCOL = SASL_SSL | SASL_PLAINTEXT
```

Accepted aliases: the code also reads `KAFKA_BOOTSTRAP_SERVER`, `KAFKA_BROKERS`,
`BOOTSTRAP_SERVERS`, `KAFKA_INPUT_TOPIC`, `KAFKA_OUTPUT_TOPIC`, `KAFKA_USERNAME`,
`KAFKA_PASSWORD` and others (see `fleetpulse/config.py`). Anything else
librdkafka needs can go in `KAFKA_EXTRA_CONFIG` as JSON.

Optional tuning: `SPEED_LIMIT_KMPH=60`, `DIESEL_PRICE_INR=90`, `IDLE_FUEL_LPH=1.8`,
`DELAY_THRESHOLD_MIN=5`, `SIM_SEED=42`.

The container also serves a health check on `PORT` (default 8080): `GET /` returns
the role and message counters. Use it if Condense asks for a port or offers
"Expose HTTP" for testing.

> **If the deploy screen has no ENV panel:** create branches `role-generator` and
> `role-insights` where the only change is the `ENV APP_ROLE=...` line in the
> `Dockerfile`, and build one application per branch.

## 4. Build the pipeline (7 blocks, limit is 10)

Open **Pipelines**, create a new pipeline (e.g. `fleetpulse-live`) and add blocks in this order:

### Block 1: Generator (Custom input connector)
- Application: `fleetpulse` (or `fleetpulse-gen`), version `v1`
- Output topic: `<team>.raw-telemetry`
- ENV: as in step 3. **Deploy.**
- Check: the Condense topic viewer shows about 12 messages per second on `raw-telemetry`.

### Block 2: Clean & Enrich (Custom transform)
- Input `<team>.raw-telemetry`, output `<team>.vehicle-state`, ENV as above. **Deploy.**
- Check: `vehicle-state` messages have `"type":"vehicle_state"`, `status`, `idle_cost_inr`.

### Block 3: Alert utility, Overspeed (prebuilt)
- Input `<team>.vehicle-state`, output `<team>.alerts`
- Title / name: `Overspeed`
- Condition: field `speed_kmph`, type **Float**, operator **>**, value **60**
- Duration: **10** seconds · Group by: **device_id**
- If it asks for a sample/schema JSON, paste one `vehicle-state` message from the topic viewer.

### Block 4: Alert utility, Long idle (prebuilt)
- Input `<team>.vehicle-state`, output `<team>.alerts`
- Title / name: `Long idle`
- Condition: field `status`, type **String**, operator **=**, value **IDLE**
- Duration: **120** seconds · Group by: **device_id**

### Block 5: Fleet Insights (Custom transform)
- Input `<team>.vehicle-state`, output `<team>.fleet-events`, ENV as above. **Deploy.**

### Block 6: Split utility (prebuilt)
- Input `<team>.fleet-events`
- Rule: field `severity`, type **String**, operator **=**, value **critical**
- Primary output (condition met): `<team>.critical-events`
- Secondary output: `<team>.routine-events`

### Block 7: HTTPS output connector (prebuilt)
- Input `<team>.critical-events`, consumer group `<team>.cg-webhook`
- HTTPS URL: a webhook you control. Options:
  - **Discord:** in a server where you are admin, go to Channel settings → Integrations → Webhooks → New → copy URL.
    Every critical event carries a `content` field, which is what Discord displays.
  - **Slack:** an incoming webhook URL (events also carry `text`).
  - **For a quick demo:** a free request-inspector URL (e.g. webhook.site) to show the POSTs arriving.
- Do not post into the hackathon's own Discord channels.

## 5. Run the dashboard

On your laptop:

```powershell
cd fleetpulse
py -3.12 -m venv .venv
.venv\Scripts\activate
pip install -r requirements-dashboard.txt
copy .env.example .env
notepad .env        # set TEAM_PREFIX and the KAFKA_* values, DASHBOARD_SOURCE=kafka
python scripts\kafka_check.py
uvicorn dashboard.server:app --host 0.0.0.0 --port 8000
```

Open http://localhost:8000. The badge should turn green: **LIVE · Condense → Kafka topics**.
The dashboard uses its own consumer group `<team>.cg-dashboard`.

### Plan B: the Kafka cluster isn't reachable from your laptop
Use Condense HTTPS output connectors to push into the dashboard instead:
1. Expose the dashboard publicly with a free tunnel, e.g.
   `cloudflared tunnel --url http://localhost:8000` (it prints an `https://…trycloudflare.com` URL),
   or deploy `Dockerfile.dashboard` to any host.
2. Set `DASHBOARD_SOURCE=http` and `INGEST_TOKEN=<random string>` in `.env`, and restart the dashboard.
3. Add HTTPS output connectors (watch the 10-block limit: replace Block 7 if needed):
   - `<team>.vehicle-state` → `https://<public-url>/ingest/state?token=<token>`
   - `<team>.fleet-events` → `https://<public-url>/ingest/events?token=<token>`
   - `<team>.alerts` → `https://<public-url>/ingest/alerts?token=<token>`

   That makes 6 base blocks + 3 = 9. The badge then reads **LIVE · Condense → HTTPS connector**.

## 6. Verify end to end

- [ ] Topic viewer: messages on all of `raw-telemetry`, `vehicle-state`, `fleet-events`, `alerts`.
- [ ] Dashboard badge is green, throughput is about 12–30 msg/s, latency is shown.
- [ ] Within about 3 minutes of (re)starting the generator: Delivered (Truck 08), harsh braking (02/09),
      fuel theft (06), device offline (12), no-entry zone (04), delay risk (07), long idle (03/10)
      tagged **Condense Alert**.
- [ ] The webhook receives the critical alerts (fuel theft, no-entry zone).
- [ ] Take a screenshot of the Condense pipeline canvas with all blocks running, for the README and video.

## Troubleshooting

| Symptom | Fix |
|---|---|
| Build fails on `pip install` | Check the build log. The image only needs `confluent-kafka`, which has wheels for `python:3.12-slim`. |
| Container restarts, log says "bootstrap servers not set" | Set `KAFKA_BOOTSTRAP_SERVERS` (or check which name Condense injects and set ours). |
| `TOPIC_AUTHORIZATION_FAILED` / `GROUP_AUTHORIZATION_FAILED` | Topic or consumer group doesn't start with your prefix. Set `TEAM_PREFIX`, `KAFKA_GROUP_ID`. |
| `UNKNOWN_TOPIC_OR_PART` | Create the topic in the Kafka portal (step 1). |
| SASL authentication failed | Mechanism or protocol mismatch. Try `SCRAM-SHA-512` / `SCRAM-SHA-256` / `PLAIN` as given by Condense. |
| Dashboard shows "Waiting for Condense pipeline…" | Check `.env` on the laptop, run `scripts/kafka_check.py`, or use Plan B. |
| No Condense Alert entries | Check Alert utility field names/types match the `vehicle-state` JSON exactly (`speed_kmph` Float, `status` String). |
| A truck stops updating after you restart the generator | Fixed: Clean & Enrich re-anchors after 3 consistent fixes. Wait a few seconds. |

Ask in `#condense-help` with your team ID, block name, the error text and when it happened. Never include passwords.

## Judge access

In the submission form (not in this repo), give judges one of:
- a link to the running pipeline in your workspace, if Condense supports sharing it, or
- clear instructions: which workspace and pipeline to open (`fleetpulse-live`), and who
  to contact for a temporary viewer login (sent privately).

Keep the pipeline and dashboard running until judging ends if you can. Note the
commit SHA you submit; judges review that exact commit.
