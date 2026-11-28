# Submission checklist (deadline Sun 29 Nov 2026, 11:59 PM IST)

The team leader submits the official Google Form pinned in `#announcements`
on Discord. Posting in Discord is **not** a submission. Submit early, since
you can resubmit and the latest complete one counts.

## Form fields → where to find them

| # | Required item | Where / what to paste |
|---|---|---|
| 01 | Team ID, team name, final members, leader contact | From your confirmation email |
| 02 | Title, short description, target user, problem | Title: **FleetPulse: real-time fleet tracking & management on Condense**. Description: first paragraph of `README.md`. Target user and problem: "The problem" section of the README |
| 03 | Link to Condense pipeline / judge access | Pipeline link from the workspace, or the instructions in `docs/CONDENSE_SETUP.md` → Judge access. Credentials go via the form only, never in the repo |
| 04 | Architecture diagram | `https://github.com/snsharma0714/fleetpulse/blob/main/docs/architecture.png` |
| 05 | Demo video (max 5 min) | Unlisted YouTube or Drive link. Script: `docs/DEMO_SCRIPT.md` |
| 06 | Public GitHub URL + full commit SHA | `https://github.com/snsharma0714/fleetpulse` and the output of `git rev-parse HEAD` |
| 07 | README with setup, deps, config vars, data generator, reproduce steps | `README.md` (+ `docs/CONDENSE_SETUP.md`) |
| 08 | Write-up (problem, solution, Condense use, stack, challenges, limitations, next steps) | `docs/WRITEUP.md` |
| 09 | Declarations (reused code/assets, licences, AI tools, outside help) | `docs/DECLARATIONS.md` (fill in mentor help / starter-kit use if any) |
| 10 | Optional: live app link | Only if you host the dashboard publicly |

## Before you submit

- [ ] Pipeline running on Condense, all blocks green; a screenshot of the canvas added to `docs/` and the README
- [ ] Replace `docs/dashboard.png` with a screenshot showing the green **LIVE · Condense** badge
- [ ] `docs/DECLARATIONS.md`: outside help and starter-kit lines filled in
- [ ] No secrets in the repo: `.env` is git-ignored; search the history for passwords and tokens.
      Revoke any key that was ever committed.
- [ ] `LICENSE` present (MIT) ✓
- [ ] Repo made **public**, then opened in a private browser window to confirm it loads
- [ ] Video, diagram and pipeline links open for someone outside the team
- [ ] Commit SHA in the form = `git rev-parse HEAD` of what's pushed
- [ ] After submitting: don't push new commits that you want judged (judges use the submitted SHA),
      don't replace the video, keep the repo public until winners are announced (by Wed 2 Dec)

## Optional: social post (rewards on Discord)

Post after submitting: what you built, the problem, how Condense powers it, a
clip or screenshot, tag teammates, **#Configure26**, tag Zeliot on LinkedIn
(RealZeliot) and Condense on Instagram (@condense.io).
