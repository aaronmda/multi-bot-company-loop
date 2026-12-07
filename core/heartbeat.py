"""Lightweight control plane. The heartbeat NEVER executes steps.

It evaluates triggers, processes the reaction queue, promotes repeated
insights, recovers stale running steps, and returns a compact JSON status
so a cheap cron can decide whether any agent actually needs to wake up.
"""

from __future__ import annotations

import random
import sqlite3
from datetime import time
from typing import Any, Optional
from zoneinfo import ZoneInfo

from core import db
from core import proposal_service as proposals
from core import worker
from core.proposal_service import STEP_QUEUED, GatesRegistry

DEFAULT_STALE_MINUTES = 30
DEFAULT_MAX_REACTION_DEPTH = 2
DEFAULT_INSIGHT_THRESHOLD = 3

# Look back far enough to catch events that still matter for triggers/reactions.
EVENT_LOOKBACK_MINUTES = 24 * 60


def _policy_limit(value: Any, default: int) -> int:
    if value is None:
        return default
    if isinstance(value, dict):
        if "limit" in value:
            return int(value["limit"])
        if "value" in value:
            return int(value["value"])
        return default
    return int(value)


def _policy_flag(value: Any, flag: str = "enabled") -> bool:
    if isinstance(value, dict):
        return bool(value.get(flag, False))
    return bool(value)


def _event_already_has_reaction(
    conn: sqlite3.Connection,
    event_id: int,
    reaction_type: Optional[str] = None,
) -> bool:
    sql = """
        SELECT id FROM ops_agent_reactions
        WHERE event_id = ? AND status IN ('queued', 'processed')
    """
    params: list[Any] = [event_id]
    if reaction_type:
        sql += " AND reaction_type = ?"
        params.append(reaction_type)
    return conn.execute(sql, params).fetchone() is not None


def _proposal_for_event_exists(
    conn: sqlite3.Connection,
    business_id: str,
    event_id: int,
) -> bool:
    """True if a non-rejected proposal already cites this source event in its templates."""
    rows = conn.execute(
        """
        SELECT step_templates_json, status
        FROM ops_mission_proposals
        WHERE business_id = ? AND status IN (?, ?)
        ORDER BY id DESC
        LIMIT 200
        """,
        (business_id, proposals.PROPOSAL_ACCEPTED, proposals.PROPOSAL_AWAITING_HUMAN),
    ).fetchall()
    for row in rows:
        for template in db.loads(row["step_templates_json"], []) or []:
            payload = template.get("payload") or {}
            if payload.get("_source_event_id") == event_id or payload.get("source_event_id") == event_id:
                return True
    return False



def _parse_hhmm(value: str) -> time:
    text = (value or "00:00").strip()
    parts = text.split(":")
    hour = int(parts[0])
    minute = int(parts[1]) if len(parts) > 1 else 0
    return time(hour, minute)


def parse_schedule_condition(condition: dict) -> dict:
    """Normalize a schedule condition, including rari-style `value: monday 06:00`."""
    tz_name = condition.get("timezone") or "America/Los_Angeles"
    window_start = condition.get("window_start")
    window_end = condition.get("window_end")
    days = condition.get("days")
    value = condition.get("value") or ""
    if isinstance(value, str) and value and (not window_start):
        tokens = value.replace(",", " ").split()
        # "daily 06:00-09:00" | "monday 06:00" | "weekday 07:00"
        day_token = None
        window_token = None
        for tok in tokens:
            if "-" in tok and any(ch.isdigit() for ch in tok):
                window_token = tok
            elif ":" in tok:
                window_token = tok if "-" in tok else f"{tok}-{tok}"
            else:
                day_token = tok
        if window_token:
            if "-" in window_token:
                start_s, end_s = window_token.split("-", 1)
                window_start = window_start or start_s
                window_end = window_end or end_s
            else:
                window_start = window_start or window_token
        if day_token and not days:
            days = day_token
    if not window_start:
        window_start = "06:00"
    if not window_end:
        # A single timestamp like "monday 06:00" opens a one-hour window.
        start_t = _parse_hhmm(window_start)
        end_hour = (start_t.hour + 1) % 24
        window_end = f"{end_hour:02d}:{start_t.minute:02d}"
    if days is None:
        days = "daily"
    once = condition.get("once_per_day")
    if once is None:
        once = True
    return {
        "timezone": tz_name,
        "window_start": window_start,
        "window_end": window_end,
        "days": days,
        "once_per_day": bool(once),
    }


def _day_matches(days, now_local) -> bool:
    if days is None or days == "daily" or days == ["daily"]:
        return True
    if isinstance(days, str):
        days = [d.strip().lower() for d in days.replace(",", " ").split() if d.strip()]
    else:
        days = [str(d).strip().lower() for d in days]
    if "daily" in days:
        return True
    weekday = now_local.strftime("%A").lower()
    abbrev = now_local.strftime("%a").lower()
    index = str(now_local.weekday())
    if "weekday" in days or "weekdays" in days:
        return now_local.weekday() < 5
    if "weekend" in days or "weekends" in days:
        return now_local.weekday() >= 5
    return weekday in days or abbrev in days or index in days


def schedule_is_open(condition: dict, last_fired_at: str | None = None) -> bool:
    """True when now is inside the local window and the once-per-day guard allows it."""
    spec = parse_schedule_condition(condition)
    tz = ZoneInfo(spec["timezone"])
    now_local = db.now_utc().astimezone(tz)
    if not _day_matches(spec["days"], now_local):
        return False
    start = _parse_hhmm(spec["window_start"])
    end = _parse_hhmm(spec["window_end"])
    current = now_local.time().replace(second=0, microsecond=0)
    if start <= end:
        in_window = start <= current < end
    else:
        # window wraps midnight
        in_window = current >= start or current < end
    if not in_window:
        return False
    if spec["once_per_day"] and last_fired_at:
        last_local = db.parse_iso(last_fired_at).astimezone(tz)
        if last_local.date() == now_local.date():
            return False
    return True


def condition_met(
    conn: sqlite3.Connection,
    business_id: str,
    condition: dict,
) -> tuple[bool, list[dict]]:
    """Evaluate a trigger condition. Returns (matched, supporting_events)."""
    if not condition:
        return False, []
    typ = condition.get("type") or condition.get("kind")

    if typ == "always":
        return True, []

    if typ in {"schedule", "scheduled", "window"}:
        # last_fired_at is applied by evaluate_triggers so this only checks the window.
        return schedule_is_open(condition, last_fired_at=None), []

    if typ in {"and", "all"}:
        supporting: list[dict] = []
        for child in condition.get("conditions", []):
            ok, evs = condition_met(conn, business_id, child)
            if not ok:
                return False, []
            supporting.extend(evs)
        return True, supporting

    if typ in {"or", "any"}:
        for child in condition.get("conditions", []):
            ok, evs = condition_met(conn, business_id, child)
            if ok:
                return True, evs
        return False, []

    if typ in {"event_tag", "event_exists"}:
        tag = condition.get("tag") or condition.get("event")
        within = condition.get("within_minutes", EVENT_LOOKBACK_MINUTES)
        events = db.fetch_recent_events(conn, business_id, tag=tag, within_minutes=within)
        # Prefer events that have not already produced a proposal or reaction.
        fresh = [
            e
            for e in events
            if not _event_already_has_reaction(conn, e["id"])
            and not _proposal_for_event_exists(conn, business_id, e["id"])
        ]
        use = fresh or []
        return (len(use) > 0), use

    if typ == "high_engagement":
        threshold = float(condition.get("threshold", 0.05))
        within = condition.get("within_minutes", 120)
        # Match either a dedicated engagement event or a published post carrying a rate.
        tags = condition.get("tags") or ["engagement", "post:published", "high_engagement"]
        matched: list[dict] = []
        seen_ids: set[int] = set()
        for tag in tags:
            for event in db.fetch_recent_events(conn, business_id, tag=tag, within_minutes=within):
                if event["id"] in seen_ids:
                    continue
                seen_ids.add(event["id"])
                payload = db.loads(event["payload_json"], {}) or {}
                rate = payload.get("engagement_rate", payload.get("engagement"))
                if rate is None:
                    # A dedicated high_engagement / engagement tag may omit the number.
                    if tag in {"engagement", "high_engagement"}:
                        rate = threshold
                    else:
                        continue
                try:
                    rate_f = float(rate)
                except (TypeError, ValueError):
                    continue
                if rate_f > 1:
                    rate_f = rate_f / 100.0
                if rate_f > threshold and not _proposal_for_event_exists(conn, business_id, event["id"]):
                    matched.append(event)
        return (len(matched) > 0), matched

    if typ == "insight_mature":
        min_confirmations = int(condition.get("min_confirmations", DEFAULT_INSIGHT_THRESHOLD))
        within = condition.get("within_minutes", EVENT_LOOKBACK_MINUTES)
        groups = _confirmed_insight_counts(conn, business_id, within)
        ripe = {key: evs for key, evs in groups.items() if len(evs) >= min_confirmations}
        # Skip keys already promoted.
        promoted = {
            (db.loads(e["payload_json"], {}) or {}).get("insight_key")
            for e in db.fetch_recent_events(
                conn, business_id, tag="insight:promoted", within_minutes=within
            )
        }
        promoted |= {
            (db.loads(e["payload_json"], {}) or {}).get("insight_key")
            for e in db.fetch_recent_events(
                conn, business_id, tag="promoted_insights", within_minutes=within
            )
        }
        ripe = {k: v for k, v in ripe.items() if k and k not in promoted}
        events = [ev for evs in ripe.values() for ev in evs]
        return (len(ripe) > 0), events

    return False, []


def _confirmed_insight_counts(
    conn: sqlite3.Connection,
    business_id: str,
    within_minutes: int,
) -> dict[str, list[dict]]:
    groups: dict[str, list[dict]] = {}
    for tag in ("insight:confirmed", "insight"):
        for event in db.fetch_recent_events(conn, business_id, tag=tag, within_minutes=within_minutes):
            payload = db.loads(event["payload_json"], {}) or {}
            key = payload.get("insight_key") or payload.get("insight") or payload.get("key")
            if not key:
                continue
            groups.setdefault(str(key), []).append(event)
    return groups


def _attach_source_event(template: dict, event: Optional[dict], depth: int) -> dict:
    out = {
        "step_kind": template["step_kind"] if "step_kind" in template else template.get("kind"),
        "owner_role": template["owner_role"] if "owner_role" in template else template.get("role"),
        "payload": dict(template.get("payload") or {}),
        "handoff": template.get("handoff"),
        "verify": template.get("verify"),
        "max_attempts": template.get("max_attempts"),
    }
    out["payload"]["_depth"] = depth
    if event is not None:
        out["payload"]["_source_event_id"] = event["id"]
        out["payload"].setdefault("source_event_id", event["id"])
    return out


def _cooldown_elapsed(last_fired_at: Optional[str], cooldown_minutes: int) -> bool:
    if not last_fired_at or cooldown_minutes <= 0:
        return True
    elapsed = (db.now_utc() - db.parse_iso(last_fired_at)).total_seconds()
    return elapsed >= cooldown_minutes * 60


def evaluate_triggers(
    conn: sqlite3.Connection,
    business_id: str,
    gates_registry: Optional[GatesRegistry] = None,
) -> list[dict]:
    """Fire enabled trigger rules whose conditions match and whose cooldown has elapsed."""
    fired: list[dict] = []
    rows = conn.execute(
        """
        SELECT * FROM ops_trigger_rules
        WHERE business_id = ? AND enabled = 1
        ORDER BY id ASC
        """,
        (business_id,),
    ).fetchall()
    for row in rows:
        rule = db.row_to_dict(row)
        condition = db.loads(rule["condition_json"], {}) or {}
        # Scheduled rules use the once-per-day window as their primary debounce;
        # a cooldown still applies as a safety net for non-schedule rules.
        if (condition.get("type") or condition.get("kind")) in {"schedule", "scheduled", "window"}:
            if not schedule_is_open(condition, last_fired_at=rule["last_fired_at"]):
                continue
            ok, events = True, []
        else:
            if not _cooldown_elapsed(rule["last_fired_at"], int(rule["cooldown_minutes"] or 0)):
                continue
            ok, events = condition_met(conn, business_id, condition)
            if not ok:
                continue
        template = db.loads(rule["proposal_template_json"], {}) or {}
        source_event = events[-1] if events else None
        parent_depth = int(source_event["depth"]) if source_event else 0
        # Trigger-created work sits one level deeper than the event that woke it
        # so a later reaction can still see the depth limit.
        depth = parent_depth if source_event is None else parent_depth
        # If the trigger is reacting to an event, treat the new work as same-depth
        # only when the condition was 'always' (no event). When driven by an
        # event, the resulting proposal inherits that event's depth (the reaction
        # path is what increments). This avoids double-counting depth when both
        # a trigger and a reaction could see the same event — reactions increment.
        step_templates = [
            _attach_source_event(t, source_event, depth)
            for t in (template.get("step_templates") or [])
        ]
        if source_event and _proposal_for_event_exists(conn, business_id, source_event["id"]):
            continue
        result = proposals.create_proposal_and_maybe_auto_approve(
            conn,
            business_id,
            source="trigger",
            proposer_role=template.get("proposer_role") or "orchestrator",
            title=template.get("title") or rule["name"],
            step_templates=step_templates,
            gates_registry=gates_registry,
        )
        conn.execute(
            "UPDATE ops_trigger_rules SET last_fired_at = ? WHERE id = ?",
            (db.now_iso(), rule["id"]),
        )
        fired.append(
            {
                "rule": rule["name"],
                "proposal_id": result["proposal_id"],
                "status": result["status"],
                "mission_id": result.get("mission_id"),
                "reject_reason": result.get("reject_reason"),
                "source_event_id": source_event["id"] if source_event else None,
            }
        )
    return fired


def _reaction_matrix(conn: sqlite3.Connection, business_id: str) -> list[dict]:
    matrix = db.get_policy(conn, business_id, "reaction_matrix", []) or []
    if isinstance(matrix, dict):
        # Allow {event_tag: {target_role, reaction_type, ...}} as a convenience.
        normalized = []
        for tag, rule in matrix.items():
            item = dict(rule)
            item.setdefault("event_tag", tag)
            normalized.append(item)
        return normalized
    return list(matrix)


def _reaction_type_cooldown_ok(
    conn: sqlite3.Connection,
    business_id: str,
    reaction_type: str,
    cooldown_minutes: int,
) -> bool:
    if cooldown_minutes <= 0:
        return True
    row = conn.execute(
        """
        SELECT created_at
        FROM ops_agent_reactions
        WHERE business_id = ? AND reaction_type = ? AND status IN ('queued', 'processed')
        ORDER BY id DESC
        LIMIT 1
        """,
        (business_id, reaction_type),
    ).fetchone()
    if row is None:
        return True
    return _cooldown_elapsed(row["created_at"], cooldown_minutes)


def process_reaction_queue(
    conn: sqlite3.Connection,
    business_id: str,
    gates_registry: Optional[GatesRegistry] = None,
    rng: Optional[random.Random] = None,
    lookback_minutes: int = EVENT_LOOKBACK_MINUTES,
) -> list[dict]:
    """Match recent events against the reaction matrix, enqueue, and propose.

    Respects probability, per-type cooldown, and max_reaction_depth (default 2).
    Events at depth >= max_reaction_depth never create another reaction, which
    is what stops ping-pong chains.
    """
    rng = rng or random.Random()
    max_depth = _policy_limit(
        db.get_policy(conn, business_id, "max_reaction_depth", {"limit": DEFAULT_MAX_REACTION_DEPTH}),
        DEFAULT_MAX_REACTION_DEPTH,
    )
    matrix = _reaction_matrix(conn, business_id)
    if not matrix:
        return []

    events = db.fetch_recent_events(conn, business_id, within_minutes=lookback_minutes)
    results: list[dict] = []

    for event in events:
        depth = int(event.get("depth") or 0)
        if depth >= max_depth:
            continue
        tags = db.loads(event["tags_json"], []) or []
        for rule in matrix:
            event_tag = rule.get("event_tag") or rule.get("tag") or rule.get("on")
            if not event_tag or event_tag not in tags:
                continue
            reaction_type = rule.get("reaction_type") or rule.get("type") or event_tag
            if _event_already_has_reaction(conn, event["id"], reaction_type):
                continue
            cooldown = int(rule.get("cooldown_minutes", rule.get("cooldown", 0)) or 0)
            if not _reaction_type_cooldown_ok(conn, business_id, reaction_type, cooldown):
                continue
            probability = float(rule.get("probability", rule.get("prob", 1.0)))
            if probability < 1.0 and rng.random() >= probability:
                # Record a skipped roll so we do not re-roll the same event forever.
                conn.execute(
                    """
                    INSERT INTO ops_agent_reactions (
                        business_id, event_id, target_role, reaction_type,
                        payload_json, status, created_at
                    )
                    VALUES (?, ?, ?, ?, ?, 'skipped', ?)
                    """,
                    (
                        business_id,
                        event["id"],
                        rule.get("target_role") or "strategist",
                        reaction_type,
                        db.dumps({"reason": "probability_miss", "probability": probability}),
                        db.now_iso(),
                    ),
                )
                continue

            target_role = rule.get("target_role") or rule.get("role") or "strategist"
            child_depth = depth + 1
            step_kind = rule.get("step_kind") or reaction_type
            title = rule.get("title") or f"{reaction_type} (event {event['id']})"
            step_templates = rule.get("step_templates") or [
                {
                    "step_kind": step_kind,
                    "owner_role": target_role,
                    "payload": {},
                }
            ]
            step_templates = [_attach_source_event(t, event, child_depth) for t in step_templates]
            payload = {
                "event_id": event["id"],
                "event_tags": tags,
                "depth": child_depth,
                "parent_depth": depth,
            }
            cur = conn.execute(
                """
                INSERT INTO ops_agent_reactions (
                    business_id, event_id, target_role, reaction_type,
                    payload_json, status, created_at
                )
                VALUES (?, ?, ?, ?, ?, 'queued', ?)
                """,
                (business_id, event["id"], target_role, reaction_type, db.dumps(payload), db.now_iso()),
            )
            reaction_id = int(cur.lastrowid)
            result = proposals.create_proposal_and_maybe_auto_approve(
                conn,
                business_id,
                source="reaction",
                proposer_role=target_role,
                title=title,
                step_templates=step_templates,
                gates_registry=gates_registry,
            )
            new_status = "processed" if result["status"] != "rejected" else "processed"
            conn.execute(
                "UPDATE ops_agent_reactions SET status = ? WHERE id = ?",
                (new_status, reaction_id),
            )
            results.append(
                {
                    "reaction_id": reaction_id,
                    "event_id": event["id"],
                    "reaction_type": reaction_type,
                    "target_role": target_role,
                    "proposal_id": result["proposal_id"],
                    "status": result["status"],
                    "mission_id": result.get("mission_id"),
                    "reject_reason": result.get("reject_reason"),
                    "depth": child_depth,
                }
            )
    return results


def promote_insights(
    conn: sqlite3.Connection,
    business_id: str,
    threshold: Optional[int] = None,
) -> list[dict]:
    """Promote repeated confirmed insights to a promoted_insights event."""
    if threshold is None:
        threshold = _policy_limit(
            db.get_policy(conn, business_id, "insight_promote_threshold", {"limit": DEFAULT_INSIGHT_THRESHOLD}),
            DEFAULT_INSIGHT_THRESHOLD,
        )
    groups = _confirmed_insight_counts(conn, business_id, EVENT_LOOKBACK_MINUTES)
    already = set()
    for tag in ("insight:promoted", "promoted_insights"):
        for event in db.fetch_recent_events(conn, business_id, tag=tag, within_minutes=EVENT_LOOKBACK_MINUTES):
            key = (db.loads(event["payload_json"], {}) or {}).get("insight_key")
            if key:
                already.add(key)

    promoted: list[dict] = []
    for key, events in groups.items():
        if key in already or len(events) < threshold:
            continue
        payload = {
            "insight_key": key,
            "confirmations": len(events),
            "source_event_ids": [e["id"] for e in events],
        }
        event_id = db.emit_event(
            conn,
            business_id,
            "strategist",
            ["promoted_insights", "insight:promoted"],
            payload,
            depth=0,
        )
        promoted.append({"insight_key": key, "confirmations": len(events), "event_id": event_id})
    return promoted


def recover_stale_steps(
    conn: sqlite3.Connection,
    business_id: str,
    stale_minutes: int = DEFAULT_STALE_MINUTES,
) -> list[dict]:
    """Fail running steps with no progress for stale_minutes and finalize missions."""
    cutoff = db.minutes_ago_iso(stale_minutes)
    rows = conn.execute(
        """
        SELECT id FROM ops_mission_steps
        WHERE business_id = ?
          AND status = ?
          AND reserved_at IS NOT NULL
          AND reserved_at <= ?
        ORDER BY id ASC
        """,
        (business_id, worker.STEP_RUNNING, cutoff),
    ).fetchall()
    recovered: list[dict] = []
    reason = f"Stale: no progress for {stale_minutes} minutes"
    for row in rows:
        result = worker.fail_step(
            conn,
            row["id"],
            reason,
            cancel_queued_siblings=True,
            emit_stale_tag=True,
        )
        recovered.append(
            {
                "step_id": row["id"],
                "mission_id": result["step"]["mission_id"] if result["step"] else None,
                "mission_status": (result["mission"] or {}).get("status"),
                "error": reason,
            }
        )
    return recovered


def queued_steps_by_role(conn: sqlite3.Connection, business_id: str) -> dict[str, int]:
    rows = conn.execute(
        """
        SELECT owner_role, COUNT(*) AS n
        FROM ops_mission_steps
        WHERE business_id = ? AND status = ?
        GROUP BY owner_role
        """,
        (business_id, STEP_QUEUED),
    ).fetchall()
    return {row["owner_role"]: int(row["n"]) for row in rows}


def awaiting_human_count(conn: sqlite3.Connection, business_id: str) -> int:
    row = conn.execute(
        """
        SELECT COUNT(*) AS n
        FROM ops_mission_proposals
        WHERE business_id = ? AND status = ?
        """,
        (business_id, proposals.PROPOSAL_AWAITING_HUMAN),
    ).fetchone()
    return int(row["n"])


def open_mission_count(conn: sqlite3.Connection, business_id: str) -> int:
    row = conn.execute(
        """
        SELECT COUNT(*) AS n
        FROM ops_missions
        WHERE business_id = ? AND status = ?
        """,
        (business_id, proposals.MISSION_OPEN),
    ).fetchone()
    return int(row["n"])


def run_heartbeat(
    conn: sqlite3.Connection,
    business_id: str,
    gates_registry: Optional[GatesRegistry] = None,
    stale_minutes: int = DEFAULT_STALE_MINUTES,
    rng: Optional[random.Random] = None,
) -> dict:
    """Run the four control-plane passes and return a compact status summary.

    Order matters: stale recovery emits mission:failed, then reactions/triggers
    can open a diagnosis proposal through the single entry point.
    """
    stale = recover_stale_steps(conn, business_id, stale_minutes=stale_minutes)
    insights = promote_insights(conn, business_id)
    reactions = process_reaction_queue(conn, business_id, gates_registry, rng=rng)
    triggers = evaluate_triggers(conn, business_id, gates_registry)

    queued = queued_steps_by_role(conn, business_id)
    waiting = awaiting_human_count(conn, business_id)
    summary = {
        "business_id": business_id,
        "ok": True,
        "kill_switch": _policy_flag(db.get_policy(conn, business_id, "global_kill_switch", {"enabled": False})),
        "shadow_mode": _policy_flag(db.get_policy(conn, business_id, "shadow_mode", {"enabled": False})),
        "stale_recovered": len(stale),
        "stale_steps": stale,
        "insights_promoted": len(insights),
        "promoted_insights": insights,
        "reactions_enqueued": len(reactions),
        "reactions": reactions,
        "triggers_fired": [t["rule"] for t in triggers],
        "trigger_results": triggers,
        "proposals_created": len(reactions) + len(triggers),
        "queued_steps_by_role": queued,
        "queued_steps_total": sum(queued.values()),
        "awaiting_human_count": waiting,
        "open_missions": open_mission_count(conn, business_id),
        "wake_agents": bool(queued) or waiting > 0,
    }
    return summary
