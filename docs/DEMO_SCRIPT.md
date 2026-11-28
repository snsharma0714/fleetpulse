# Demo video script (max 5:00)

The rules say the video must show: **the mobility scenario, the input events,
the Condense pipeline running, the transformed output, what the user sees,
and which parts are simulated.** This script covers all of it in about 4:45.

## Before you hit record

1. The pipeline is deployed and green on Condense. The dashboard is open at
   `http://localhost:8000` in a 1440×900-ish browser window, with the notifications toast area visible.
2. Have these tabs ready, in order:
   1. `docs/architecture.png` (or the README on GitHub)
   2. The Condense **pipeline canvas** (all 7 blocks running)
   3. The Condense **topic viewer** on `<team>.raw-telemetry`
   4. The FleetPulse dashboard
   5. The webhook target (Discord channel or webhook.site)
3. **About 60 seconds before you reach the dashboard part, restart the Generator block.**
   Scripted events then land on camera: delivery ~45 s, harsh braking ~50 s,
   fuel theft ~95 s, offline ~100 s, no-entry zone ~150 s after the restart.
   (Practice once. If timing slips, just narrate what's already in the alert feed.)
4. Record at 1080p. Use OBS or the Windows Game Bar (Win+Alt+R). Speak slowly.

## Script

| Time | Screen | Say (roughly) |
|---|---|---|
| 0:00–0:25 | Dashboard (wide) | "This is FleetPulse, a live control room for a delivery fleet manager in Bengaluru. Twelve trucks run from a Peenya depot to stores across the city. The manager's problems are things you only find out about too late: engines idling, deliveries running late, fuel theft, trucks entering no-entry zones. FleetPulse catches them in real time." |
| 0:25–1:05 | Architecture diagram | "Everything in the dashed box runs on Condense. Our generator is a custom input connector producing telematics packets. Transform 1 cleans and enriches them. Condense's prebuilt Alert utility handles duration rules like 'over 60 for 10 seconds'. Transform 2 adds geofences, fuel-theft detection, ETA and driver scoring. A Split utility routes critical events to an HTTPS connector that notifies the manager. The dashboard reads the Condense Kafka topics." |
| 1:05–1:35 | Condense pipeline canvas | "Here's the pipeline running in our Condense workspace: generator, Clean and Enrich, two Alert utilities, Fleet Insights, Split, and the HTTPS connector. Seven blocks, all deployed." Hover over a block to show it is running. |
| 1:35–2:05 | Topic viewer: `raw-telemetry`, then `vehicle-state` | "Input events: one packet per truck per second, with GPS, speed, ignition, fuel and odometer. Some are deliberately bad, like this one with no GPS fix, and Transform 1 drops them. After Transform 1 each message has a status, running totals and the rupee cost of idling so far." |
| 2:05–2:30 | Dashboard: header + KPIs | "Back on the dashboard, the green badge shows we're live from Condense. Here's throughput and end-to-end latency, from the truck packet to the screen. The KPIs: vehicles online, utilisation, on-time deliveries, driver score, and bad packets filtered upstream." |
| 2:30–3:30 | Alerts appear live | As they happen: "Truck 06 just stopped with the engine off, and its fuel dropped sharply: fuel theft suspected." Click the toast so the map flies there. "Truck 12's tracker went silent: device offline." "Truck 04 just cut through the CBD heavy-vehicle no-entry zone." Point at the red circle. "These purple-tagged ones come straight from Condense's Alert utility: overspeeding for ten seconds, long idling." |
| 3:30–4:00 | Click Truck 07 in the table | "Truck 07 is stuck in traffic. We compare its ETA, from road distance left and its recent average speed, against the promised time, and warned the manager about 40 minutes ahead that it will be late, while there's still time to call the customer or reassign." |
| 4:00–4:20 | Webhook tab | "Critical events also leave Condense through the HTTPS connector. Here they arrive on the manager's Discord, with no dashboard needed." |
| 4:20–4:40 | Idle-cost tile, then table sorted by eye | "And the money: this tile is diesel burned idling, live, with a projection of about ₹X per month for this fleet at the current rate. Trucks 03 and 10 are the worst offenders, which tells the manager exactly who to coach." |
| 4:40–4:55 | Dashboard | "To be clear about what's simulated: the trucks, drivers and their behaviour are synthetic, on real OpenStreetMap roads. The pipeline, the transforms and the alerts are running live on Condense. Code, setup steps and limitations are in our public GitHub repo. Thanks!" |

## Checklist for the video

- [ ] Shows the Condense pipeline running (not a screenshot), the input events, the transformed output and the dashboard
- [ ] Says out loud which parts are simulated
- [ ] 5:00 or shorter
- [ ] Uploaded as unlisted on YouTube or Google Drive ("anyone with the link"), opened in a private window to confirm it plays
- [ ] No passwords, tokens or Kafka logins visible anywhere (check the ENV panels before recording!)
