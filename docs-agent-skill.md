# Autonomous Business Loop

A reusable, business-agnostic operating system for a team of bots. The **core loop is fixed**. Only a business adapter (step kinds, caps, human gates, trigger rules, reaction matrix) changes when you apply it to a new venture.

Engine: this repository
Database: `loop.db` next to `cli.py` (created on `init`; override with `AUTONOMOUS_LOOP_DB`)
Stdlib-only Python 3. No pip installs. Never vendor an LLM SDK or agent framework into this control plane.

Use this skill whenever you design, extend, or run a closed-loop bot team (content, agency, grants, ops). Load it before you add a trigger, flip `shadow_mode`, or create a second business adapter.

## Two layers

**Core Loop (fixed).** Seven original invariants, plus the verification, promotion, and login-handoff rules below. Six role archetypes (Orchestrator, Scout, Builder, Observer, Distributor, Strategist). Eight portable state tables, every row keyed by `business_id` so Bob's content loop and Morpheus's agency pipeline can share one database.

**Business Adapter Layer (swappable).** Only four config blocks change per business: step kinds, `ops_policy` caps and human-approval gates, trigger rules, and the reaction matrix. Seed with a shadow-mode dry run before going live.

## Invariants (do not break)

1. **Single proposal entry point.** Every new idea goes through `create_proposal_and_maybe_auto_approve()`. Triggers, reactions, and manual CLI proposes all use it. Nothing else may insert missions or steps.
2. **Reject at the gate.** Cap failures write a rejected proposal, a `reject_reason`, and a `proposal:rejected` event. They never enqueue dead steps.
3. **Single executor authority.** A step is `running` only after an atomic `claim_next_step`.
4. **Atomic mission finalization.** A mission is `succeeded` only if every step succeeded. Any failed step fails the mission once no siblings are still in flight. Escalated steps finalize the mission as `escalated`.
5. **Lightweight heartbeat.** The heartbeat never executes steps. It returns `queued_steps_by_role` and `awaiting_human_count` so a cheap cron wakes an agent only when there is work.
6. **30-minute stale-step recovery.** Running steps older than 30 minutes are failed (`Stale: no progress for N minutes`) and their mission is finalized. Stale recovery does not retry.
7. **Cooldown and depth limits.** Triggers respect `cooldown_minutes`. Reactions increment depth and stop at `max_reaction_depth` (default 2).
8. **Verify with evidence, retry with a bound.** Completing a step with `verify` checks records evidence. Failures requeue up to `retry_policy.max_attempts` (default 3: two transient retries, one schema repair, then escalate). The model does not get to enlarge its own budget.
9. **Promotion gate.** `shadow_mode` can be turned off only after the gate passes. Demoting back to shadow mode is always allowed. Autonomy is a runtime privilege, not a permanent setting.
10. **Login handoff, never a password in chat.** An auth wall parks the step. Credentials in output, evidence, or a handoff packet escalate immediately. The human authenticates in the session; the bot resumes after.

## The 7-step operating loop

Map every unit of work onto rari's DEFINE / SELECT / ACT / REMEMBER / OBSERVE / AUTHORIZE / EXPLAIN cycle. This is the semantic contract; the SQLite engine is the harness that enforces it.

| Phase | Meaning | Where it lives |
| --- | --- | --- |
| DEFINE | Turn a request into a contract (objective, done_when, constraints) | Proposal + step `handoff` + `verify` |
| SELECT | Expose only relevant context and the smallest useful tool surface | Step payload, adapter tool/role contract |
| ACT | Claim and do the work | `claim_next_step` + the owning bot |
| REMEMBER | Preserve durable state outside the chat | The 8 tables, artifacts on disk, handoff packets |
| OBSERVE | Collect evidence and check it independently of the first answer | `verify` checks, `evidence_json` |
| AUTHORIZE | Gate consequential actions | `human_gate_step_kinds`, promotion gate, login handoff |
| EXPLAIN | Record what happened | Receipts in `ops_action_runs.receipt_json` |

Approval is drawn by **reversibility**, not task size. Reversible work (research, draft, classify, stage) should finish automatically. Irreversible work (send, publish, purchase, delete, change production, accept legal terms) parks for a human. Do not stall the whole mission at 10% because a later step needs approval — complete the reversible 90%, then stop at the boundary.

## Handoff packets

Pass ownership, not transcripts. A packet is stored on the step (`handoff_json`) and copied to the next queued sibling on a successful complete:

```json
{
  "from": "scout",
  "to": "builder",
  "objective": "draft the launch analysis",
  "artifacts": ["evidence-pack.json", "outline.md"],
  "decisions": ["focus on household robots"],
  "constraints": ["no unverified performance claims"],
  "open_questions": ["confirm enterprise availability"],
  "next_gate": "review_copy"
}
```

The artifact carries the detail. The packet carries the state. The thread carries the discussion. Do not ask one chat window to be all three.

## Verification, retry, escalation

A production loop needs five things:

- TARGET — what success means (`verify` / `done_when`)
- EVIDENCE — how the result is checked
- FEEDBACK — the exact gap (stored on the step)
- BOUND — how many retries are allowed (`retry_policy`)
- ESCALATION — what happens when retries fail (step and mission become `escalated`)

Supported check types: `required_fields`, `forbidden_pattern`, `required_pattern`, `boolean_flag`, `min_length`, `claim_map`, `evidence_present`.

Never use one vague prompt for generation and approval. The builder produces the artifact; the checks (and a separate observer role) test it against an explicit rubric.

## Promotion gate

Before turning `shadow_mode` off:

```
promotion_gate:
  minimum_clean_runs: 5
  verification_pass_rate: 1.0
  unresolved_side_effects: 0
  rollback_tested: true
  approval_policy_tested: true
  receipt_complete: true
```

A clean run is a succeeded action run with at least one passing verify check and a complete receipt. `approval_policy_tested` is set automatically when a human-gated `publish_post` is approved. `rollback_tested` must be recorded explicitly after a real rollback drill.

```bash
python3 cli.py promotion-check --business bob_botwatch
python3 cli.py record-promotion-evidence --business bob_botwatch --rollback-tested
# set-policy will refuse shadow_mode={"enabled":false} until the gate passes
```

The autonomy ladder is: observe → prepare (shadow) → execute with approval → run by schedule or trigger → coordinate specialists. Move down the ladder when a routine degrades.

## Receipts

Every claim/complete/fail/retry/escalate writes to `ops_action_runs`. A finished run stores a receipt (`receipt_json`) with artifacts, evidence, verification, handoff, shadow flag, and counts for completed / sent / published / waiting_for_approval. Weekly audits should read receipts, then spot-check one artifact. The bot is not the only judge of its own history.

```bash
python3 cli.py receipts --business bob_botwatch
```

## Scheduled triggers

`ops_trigger_rules.condition_json` may use `"type": "schedule"` with a local window (default timezone `America/Los_Angeles`) and `once_per_day: true`. Example: `{"type": "schedule", "value": "daily 06:00-09:00", "timezone": "America/Los_Angeles"}`. A schedule should point at a previously tested routine, not invent a new workflow every morning.

## Login handoff

If a bot hits an authentication wall:

```bash
python3 cli.py park-login --step-id ID
```

The human authenticates in the session. The bot continues after control returns. Chats are coordination surfaces, not secret stores. Shared computers share sessions and logins — a bot name is not a credential boundary.

## Schema (8 tables, additive columns)

`ops_mission_proposals`, `ops_missions`, `ops_mission_steps`, `ops_agent_events`, `ops_policy`, `ops_trigger_rules`, `ops_agent_reactions`, `ops_action_runs`.

Additive columns (never drop or rewrite live rows):

- `ops_mission_steps`: `handoff_json`, `verify_json`, `evidence_json`, `attempt`, `max_attempts`
- `ops_action_runs`: `receipt_json`

`init` upserts adapter config without wiping missions. It will not overwrite `shadow_mode`, `global_kill_switch`, `promotion_evidence`, or a trigger's `enabled` flag. Use `init --reset` only when the owner explicitly wants a clean slate.

Daily caps use America/Los_Angeles midnights.

## First adapter: bob_botwatch

`@your_handle` robotics content engine. Shadow mode starts on.

| Role | Who | Owns |
| --- | --- | --- |
| orchestrator | Adriana | Intake, heartbeat, routing, escalation |
| scout | Bob (Botwatch) | Scan the 4 robotics sectors |
| builder | Bob (Botwatch) | Draft `@your_handle` posts/threads |
| observer | Adriana | Quality and accuracy check (separate from the builder) |
| distributor | Bob (Botwatch) | Queue the final post; `publish_post` is human-gated |
| strategist | Bob (Botwatch) | Engagement analysis and failure diagnosis |

Sectors: household chore robots, military/defense robotics, companion robots, passive-income autonomous fleets.

Caps: 12 proposals/day, 5 open missions, 6 drafts/day, 3 X posts/day. Human-gated: `publish_post` only.

Cycle-2 draft rules (baked into the daily scan's draft step): native media attached to the post, no URL in the main post text, end with a closing question.

### Daily scan trigger (built, left disabled)

`daily_robotics_scan` proposes `scan_robotics_news` + `draft_post` once per day in the 6:00–9:00 AM America/Los_Angeles window. It is **disabled** until the owner approves turning it on.

```bash
python3 cli.py trigger enable --business bob_botwatch --name daily_robotics_scan
```

Disable later with `trigger disable` and the same `--name`.

## CLI (Adriana and Bob)

```bash
python3 cli.py init --business bob_botwatch
python3 cli.py heartbeat --business bob_botwatch
python3 cli.py status --business bob_botwatch

python3 cli.py propose --business bob_botwatch \
  --source manual --role scout --title "Scan robotics sectors" \
  --steps '[{"step_kind":"scan_robotics_news","owner_role":"scout","payload":{}}]'

python3 cli.py claim --business bob_botwatch --role scout
python3 cli.py complete --step-id ID \
  --output '{"headlines":[...]}' --evidence '{"sources":[...]}' \
  --handoff '{"to":"builder","objective":"draft from this scan","artifacts":["headlines.json"],"next_gate":"draft_post"}' \
  --summary "Scan complete"

python3 cli.py fail --step-id ID --error "tool timeout" --retry --kind transient
python3 cli.py approve --proposal-id ID
python3 cli.py reject --proposal-id ID --reason "Hold"
python3 cli.py park-login --step-id ID
```

Run heartbeat every 5–15 minutes. Wake a bot only when `wake_agents` is true or `queued_steps_by_role` / `awaiting_human_count` is non-zero.

## Tests

```bash
python3 -m unittest discover -s tests -v
```

Tests use a temp database only. Never `--reset` live `loop.db` unless the owner asks.

## Adding a second business

Create `adapters/<business_id>.py` with `BUSINESS_ID`, `ROLES`, `STEP_KINDS`, `POLICIES`, `TRIGGER_RULES`, `STEP_KIND_GATES`, and `seed(conn)`. Register it in `adapters/__init__.py`. Do not change core invariants. Start in `shadow_mode`, with a narrow first job (visible, verifiable in under a minute), and promote only through the gate.

## Chief-of-staff topology

The Orchestrator (Adriana, for bob_botwatch) owns intake, decomposition, routing, deadlines, and escalation. Specialists own the work inside their lane. A group of bots receives an objective, not a pre-written task list. If the human still has to copy artifacts between bots and tell each one when to start, the system is connected but not coordinated.

Start with one reliable recurring job, then expand around evidence. Do not create five generalist "smart assistants."
