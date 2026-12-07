# multi-bot-company-loop (Autonomous Business Loop)

Portable Python + SQLite control plane shared by a team of bots. The **core loop is fixed**; only a business adapter changes when you apply it to a new venture.

This repository is the engine.
Default database: `loop.db` next to `cli.py`, created on `init` (override with `AUTONOMOUS_LOOP_DB`).

Stdlib only — no pip installs.

## Invariants (do not break)

1. **Single proposal entry point.** Every new idea goes through `create_proposal_and_maybe_auto_approve()`.
2. **Reject at the gate.** Cap failures write a rejected proposal, a `reject_reason`, and a `proposal:rejected` event. They never enqueue dead steps.
3. **Single executor authority.** A step is `running` only after an atomic `claim_next_step`.
4. **Atomic mission finalization.** A mission is `succeeded` only if every step succeeded. Any failed step fails the mission once no siblings are still in flight. Escalated steps (retry exhaustion or a login wall) finalize the mission as `escalated`.
5. **Lightweight heartbeat.** The heartbeat never executes steps. It returns `queued_steps_by_role` and `awaiting_human_count` so a cheap cron wakes an agent only when there is work.
6. **30-minute stale-step recovery.** Running steps older than 30 minutes are failed (`Stale: no progress for N minutes`) and their mission is finalized.
7. **Cooldown and depth limits.** Triggers respect `cooldown_minutes`. Reactions increment depth and stop at `max_reaction_depth` (default 2) so chains cannot ping-pong forever.
8. **Verify with evidence, retry with a bound.** Completing a step with `verify` checks records evidence. Failures requeue up to `retry_policy.max_attempts` (default 3) and then escalate to a human. The model does not get to enlarge its own budget.
9. **Promotion gate.** `shadow_mode` can be turned off only after the gate passes (5 clean verified receipts, 100% verification pass rate, no unresolved side effects, rollback tested, approval policy tested). Demoting back to shadow mode is always allowed.
10. **Login handoff, never a password in chat.** An auth wall parks the step (`park-login`). Credentials in output, evidence, or a handoff packet escalate immediately.

## Layout

```
core/db.py                 8 portable tables, all keyed by business_id
core/proposal_service.py   single entry point + human approve/reject
core/worker.py             claim / complete / fail / finalize / receipts
core/heartbeat.py          triggers (incl. schedule windows), reactions, stale recovery
core/handoff.py            structured handoff packets
core/verify.py             per-step checks + bounded retry / escalation
core/promotion.py          promotion gate before leaving shadow_mode
adapters/bob_botwatch.py   first business adapter (@your_handle robotics content)
cli.py                     bot and cron interface
tests/test_dry_run.py      original shadow-mode dry run (temp DB only)
tests/test_rari_upgrades.py  handoff, verify, retry, promotion, schedule
loop.db                    created on `init` (not committed)
```

The same engine can run `bob_botwatch` today and a Morpheus agency pipeline tomorrow side-by-side in this database (or in a separate file) without changing core code.

## bob_botwatch adapter

| Role          | Who              | Work                                      |
|---------------|------------------|-------------------------------------------|
| orchestrator  | Adriana          | Heartbeat, routing, approvals             |
| scout         | Bob (Botwatch)   | Scan 4 robotics sectors                   |
| builder       | Bob (Botwatch)   | Draft `@your_handle` posts/threads       |
| observer      | Adriana          | Quality and accuracy check on drafts      |
| distributor   | Bob (Botwatch)   | Queue the final post                      |
| strategist    | Bob (Botwatch)   | Engagement analysis and failure diagnosis |

`publish_post` is **human-gated**. Shadow mode starts **on** (3-day shakedown): outward posts are logged, not sent. Daily X quota is 3. Daily draft cap is 6. Daily proposal cap is 12. Max open missions is 5.

Robotics sectors: household chore robots, industrial/warehouse robots, humanoids, autonomous mobile robots.

## CLI (Adriana and Bob)

Daily caps use America/Los_Angeles midnights.

```bash
# One-time (or clean) init
python3 cli.py init --business bob_botwatch
python3 cli.py init --business bob_botwatch --reset

# Heartbeat — run on a 5–15 min cron. Inspect wake_agents / queued_steps_by_role
# / awaiting_human_count before waking a bot.
python3 cli.py heartbeat --business bob_botwatch

# Snapshot
python3 cli.py status --business bob_botwatch

# Bob (scout) kicks off a scan, or scout+draft together
python3 cli.py propose --business bob_botwatch \
  --source manual --role scout --title "Scan robotics sectors" \
  --steps '[{"step_kind":"scan_robotics_news","owner_role":"scout","payload":{"sectors":["household_chore_robots","industrial_warehouse_robots","humanoid_robots","autonomous_mobile_robots"]}}]'

python3 cli.py claim --business bob_botwatch --role scout
python3 cli.py complete --step-id ID \
  --output '{"headlines":[]}' --summary "Scan complete"

# Bob (builder)
python3 cli.py propose --business bob_botwatch \
  --role builder --title "Draft post on humanoids" \
  --step-kind draft_post --owner builder \
  --payload '{"sector":"humanoid_robots"}'

python3 cli.py claim --business bob_botwatch --role builder
python3 cli.py complete --step-id ID \
  --output '{"text":"..."}' --summary "Draft ready"

# Completing a draft emits draft:ready; the next heartbeat proposes review_copy
# for Adriana (observer).
python3 cli.py claim --business bob_botwatch --role observer
python3 cli.py complete --step-id ID \
  --output '{"ok":true}' --summary "Copy approved"

# Publishing stays held until the owner (or the orchestrator bot on their instruction) approves.
python3 cli.py propose --business bob_botwatch \
  --role distributor --title "Publish approved draft" \
  --step-kind publish_post --owner distributor \
  --payload '{"text":"..."}'

python3 cli.py approve --proposal-id ID
# or
python3 cli.py reject --proposal-id ID --reason "Hold for later"

python3 cli.py claim --business bob_botwatch --role distributor
# In shadow mode, log the post, do not send it, then complete the step.
python3 cli.py complete --step-id ID \
  --output '{"shadow":true,"posted":false}' --summary "Shadow: logged, not posted"

# Fail a stuck or bad step
python3 cli.py fail --step-id ID --error "Could not find sources"

# Policy
python3 cli.py set-policy --business bob_botwatch \
  --key shadow_mode --value '{"enabled":false}'
```

## Tests

```bash
python3 -m unittest discover -s tests -v
```


## What's new (28 Nov 2026)

Incorporated rari's (@0xwhrrari) article "Grok Bot: The AI Team That Never Sleeps" and reviewed the 14 repos in akarixbt's post. The 8-table schema is unchanged; new fields were added additively (`handoff_json`, `verify_json`, `evidence_json`, `attempt`, `max_attempts` on steps; `receipt_json` on action runs). Live `loop.db` rows were not reset.

Handoff packets use `from` / `to` / `objective` / `artifacts` / `decisions` / `constraints` / `open_questions` / `next_gate` and are passed to the next queued sibling on a successful complete.

`daily_robotics_scan` is seeded **disabled**. It proposes a morning `scan_robotics_news` + `draft_post` in the 6–9 AM America/Los_Angeles window, with Bob's cycle-2 rules baked into the draft verify checks and handoff constraints: native media, no URL in the main post, closing question.

Enable it only after the owner approves:

```bash
python3 cli.py trigger enable --business bob_botwatch --name daily_robotics_scan
```

Other new commands:

```bash
python3 cli.py promotion-check --business bob_botwatch
python3 cli.py record-promotion-evidence --business bob_botwatch --rollback-tested
python3 cli.py complete --step-id ID --output '{...}' --evidence '{...}' --handoff '{...}' --summary "..."
python3 cli.py park-login --step-id ID
python3 cli.py receipts --business bob_botwatch
python3 cli.py trigger list --business bob_botwatch
```

`set-policy` will refuse `shadow_mode={"enabled":false}` until the promotion gate passes (use `--force` only as an explicit owner override).

## Notes
- The default timezone for daily limits and schedule windows is `America/Los_Angeles` (see `core/db.py`); change `LOCAL_TZ` for your own.
- Bot names in the example adapter (Adriana, Bob, ...) are just role labels; rename them in `adapters/bob_botwatch.py`.
- Quick start: `python3 cli.py init --business bob_botwatch` then `python3 cli.py --help`; tests: `python3 -m unittest discover -s tests -v`.
- `docs-agent-skill.md` is a longer agent-facing guide to the same CLI.

> Built with Grok.

## License
MIT
