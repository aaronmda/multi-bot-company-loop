"""Single entry point for every new mission: cap-gate, then auto-approve or hold.

Nothing else in the engine is allowed to insert missions or steps. Triggers,
reactions, CLI proposes, and human follow-ups all flow through
create_proposal_and_maybe_auto_approve() so a rejected idea never becomes
queued work.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Callable, Optional

from core import db

# gates_registry: step_kind -> callable(conn, business_id, step_template) -> Optional[str]
# Return a reject_reason string to block the whole proposal, or None to allow.
GateFn = Callable[[sqlite3.Connection, str, dict], Optional[str]]
GatesRegistry = dict[str, GateFn]

PROPOSAL_ACCEPTED = "accepted"
PROPOSAL_REJECTED = "rejected"
PROPOSAL_AWAITING_HUMAN = "awaiting_human"

MISSION_OPEN = "open"
MISSION_SUCCEEDED = "succeeded"
MISSION_FAILED = "failed"

STEP_QUEUED = "queued"


def _policy_flag(value: Any, flag: str = "enabled") -> bool:
    if isinstance(value, dict):
        return bool(value.get(flag, False))
    return bool(value)


def _policy_limit(value: Any, default: Optional[int] = None) -> Optional[int]:
    if value is None:
        return default
    if isinstance(value, dict):
        if "limit" in value:
            return int(value["limit"])
        return default
    return int(value)


def _human_gate_kinds(conn: sqlite3.Connection, business_id: str) -> set[str]:
    raw = db.get_policy(conn, business_id, "human_gate_step_kinds", [])
    if isinstance(raw, dict):
        raw = raw.get("step_kinds", raw.get("kinds", []))
    return set(raw or [])


def _auto_approve_allows(conn: sqlite3.Connection, business_id: str, step_kinds: list[str]) -> bool:
    policy = db.get_policy(conn, business_id, "auto_approve", {"enabled": False})
    if not _policy_flag(policy):
        return False
    allowed = set(policy.get("allowed_step_kinds", []) if isinstance(policy, dict) else [])
    if not allowed:
        # Enabled with an empty allow-list means "auto-approve only if no
        # step is human-gated" — conservative: require an explicit list.
        return False
    return all(kind in allowed for kind in step_kinds)


def _count_todays_proposals(
    conn: sqlite3.Connection,
    business_id: str,
    exclude_proposal_id: Optional[int] = None,
) -> int:
    """Count proposals created today that consumed a cap slot (not rejected)."""
    start = db.local_day_start_iso()
    sql = """
        SELECT COUNT(*) AS n
        FROM ops_mission_proposals
        WHERE business_id = ?
          AND created_at >= ?
          AND status IN (?, ?)
    """
    params: list = [business_id, start, PROPOSAL_ACCEPTED, PROPOSAL_AWAITING_HUMAN]
    if exclude_proposal_id is not None:
        sql += " AND id != ?"
        params.append(exclude_proposal_id)
    row = conn.execute(sql, params).fetchone()
    return int(row["n"])


def _count_open_missions(conn: sqlite3.Connection, business_id: str) -> int:
    row = conn.execute(
        """
        SELECT COUNT(*) AS n
        FROM ops_missions
        WHERE business_id = ? AND status = ?
        """,
        (business_id, MISSION_OPEN),
    ).fetchone()
    return int(row["n"])


def count_todays_step_kind_proposals(
    conn: sqlite3.Connection,
    business_id: str,
    step_kind: str,
    exclude_proposal_id: Optional[int] = None,
) -> int:
    """Non-rejected proposals created today that include the given step kind."""
    start = db.local_day_start_iso()
    sql = """
        SELECT id, step_templates_json
        FROM ops_mission_proposals
        WHERE business_id = ?
          AND created_at >= ?
          AND status IN (?, ?)
    """
    params: list = [business_id, start, PROPOSAL_ACCEPTED, PROPOSAL_AWAITING_HUMAN]
    if exclude_proposal_id is not None:
        sql += " AND id != ?"
        params.append(exclude_proposal_id)
    rows = conn.execute(sql, params).fetchall()
    count = 0
    for row in rows:
        templates = db.loads(row["step_templates_json"], [])
        if any(t.get("step_kind") == step_kind for t in templates):
            count += 1
    return count


def _normalize_templates(step_templates: list[dict] | None) -> list[dict]:
    if not step_templates:
        return []
    normalized = []
    for raw in step_templates:
        if not isinstance(raw, dict):
            raise ValueError("each step template must be an object")
        kind = raw.get("step_kind") or raw.get("kind")
        role = raw.get("owner_role") or raw.get("role")
        if not kind or not role:
            raise ValueError("each step template needs step_kind and owner_role")
        payload = raw.get("payload") or raw.get("payload_json") or {}
        if isinstance(payload, str):
            payload = db.loads(payload, {})
        handoff = raw.get("handoff") or raw.get("handoff_json") or payload.get("handoff")
        verify = raw.get("verify") or raw.get("verify_json") or payload.get("verify")
        if isinstance(handoff, str):
            handoff = db.loads(handoff, {})
        if isinstance(verify, str):
            verify = db.loads(verify, [])
        max_attempts = raw.get("max_attempts", payload.get("max_attempts"))
        normalized.append(
            {
                "step_kind": str(kind),
                "owner_role": str(role),
                "payload": payload,
                "handoff": handoff,
                "verify": verify,
                "max_attempts": max_attempts,
            }
        )
    return normalized


def _insert_proposal(
    conn: sqlite3.Connection,
    business_id: str,
    source: str,
    proposer_role: str,
    title: str,
    step_templates: list[dict],
    status: str,
    reject_reason: Optional[str],
) -> int:
    cur = conn.execute(
        """
        INSERT INTO ops_mission_proposals (
            business_id, source, proposer_role, title, step_templates_json,
            status, reject_reason, created_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            business_id,
            source,
            proposer_role,
            title,
            db.dumps(step_templates),
            status,
            reject_reason,
            db.now_iso(),
        ),
    )
    return int(cur.lastrowid)


def _create_mission_and_steps(
    conn: sqlite3.Connection,
    business_id: str,
    proposal_id: int,
    title: str,
    step_templates: list[dict],
    source_role: str,
    depth: int,
) -> int:
    now = db.now_iso()
    cur = conn.execute(
        """
        INSERT INTO ops_missions (
            business_id, proposal_id, title, status, created_at, finalized_at
        )
        VALUES (?, ?, ?, ?, ?, NULL)
        """,
        (business_id, proposal_id, title, MISSION_OPEN, now),
    )
    mission_id = int(cur.lastrowid)
    for template in step_templates:
        payload = dict(template.get("payload") or {})
        payload.setdefault("_depth", depth)
        payload.setdefault("_proposal_id", proposal_id)
        from core.handoff import normalize_handoff
        handoff = template.get("handoff") or payload.get("handoff")
        packet = None
        if handoff:
            packet = normalize_handoff(
                handoff,
                default_from=template.get("owner_role") or "",
            )
        verify = template.get("verify") or payload.get("verify") or []
        max_attempts = template.get("max_attempts", payload.get("max_attempts"))
        conn.execute(
            """
            INSERT INTO ops_mission_steps (
                business_id, mission_id, step_kind, owner_role, payload_json,
                status, reserved_at, output_json, last_error, created_at, updated_at,
                handoff_json, verify_json, evidence_json, attempt, max_attempts
            )
            VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?, ?, ?, NULL, 1, ?)
            """,
            (
                business_id,
                mission_id,
                template["step_kind"],
                template["owner_role"],
                db.dumps(payload),
                STEP_QUEUED,
                now,
                now,
                db.dumps(packet) if packet is not None else None,
                db.dumps(verify) if verify else None,
                int(max_attempts) if max_attempts is not None else None,
            ),
        )
    db.emit_event(
        conn,
        business_id,
        source_role,
        ["mission:created"],
        {"proposal_id": proposal_id, "mission_id": mission_id, "title": title, "depth": depth},
        depth=depth,
    )
    return mission_id


def _evaluate_gates(
    conn: sqlite3.Connection,
    business_id: str,
    step_templates: list[dict],
    gates_registry: Optional[GatesRegistry],
    exclude_proposal_id: Optional[int] = None,
) -> Optional[str]:
    """Return a reject_reason or None if the proposal may proceed."""
    kill = db.get_policy(conn, business_id, "global_kill_switch", {"enabled": False})
    if _policy_flag(kill):
        return "global_kill_switch enabled"

    cap = db.get_policy(conn, business_id, "daily_proposal_cap", None)
    limit = _policy_limit(cap)
    if limit is not None and _count_todays_proposals(
        conn, business_id, exclude_proposal_id=exclude_proposal_id
    ) >= limit:
        return f"daily_proposal_cap reached ({limit})"

    open_cap = db.get_policy(conn, business_id, "max_open_missions", None)
    open_limit = _policy_limit(open_cap)
    if open_limit is not None and _count_open_missions(conn, business_id) >= open_limit:
        return f"max_open_missions reached ({open_limit})"

    if not step_templates:
        return "proposal has no step templates"

    registry = gates_registry or {}
    for template in step_templates:
        kind = template["step_kind"]
        gate = registry.get(kind)
        if gate is None:
            continue
        reason = gate(
            conn, business_id, template, exclude_proposal_id=exclude_proposal_id
        )
        if reason:
            return reason
    return None


def _proposal_depth(step_templates: list[dict], default: int = 0) -> int:
    depths = []
    for template in step_templates:
        payload = template.get("payload") or {}
        if "_depth" in payload:
            depths.append(int(payload["_depth"]))
        elif "depth" in payload:
            depths.append(int(payload["depth"]))
    return max(depths) if depths else default


def create_proposal_and_maybe_auto_approve(
    conn: sqlite3.Connection,
    business_id: str,
    source: str,
    proposer_role: str,
    title: str,
    step_templates: list[dict],
    gates_registry: Optional[GatesRegistry] = None,
) -> dict:
    """The only function that may create proposals, missions, and queued steps.

    Rejects immediately at the cap gate (never enqueues dead steps). Human-gated
    step kinds hold the proposal at awaiting_human until approve_human_proposal().
    """
    templates = _normalize_templates(step_templates)
    kinds = [t["step_kind"] for t in templates]
    depth = _proposal_depth(templates, 0)

    reason = _evaluate_gates(conn, business_id, templates, gates_registry)
    if reason:
        proposal_id = _insert_proposal(
            conn, business_id, source, proposer_role, title, templates,
            PROPOSAL_REJECTED, reason,
        )
        db.emit_event(
            conn,
            business_id,
            proposer_role,
            ["proposal:rejected"],
            {
                "proposal_id": proposal_id,
                "title": title,
                "source": source,
                "reject_reason": reason,
                "step_kinds": kinds,
            },
            depth=depth,
        )
        return {
            "proposal_id": proposal_id,
            "status": PROPOSAL_REJECTED,
            "reject_reason": reason,
            "mission_id": None,
        }

    human_kinds = _human_gate_kinds(conn, business_id)
    needs_human = any(kind in human_kinds for kind in kinds) or not _auto_approve_allows(
        conn, business_id, kinds
    )

    if needs_human:
        proposal_id = _insert_proposal(
            conn, business_id, source, proposer_role, title, templates,
            PROPOSAL_AWAITING_HUMAN, None,
        )
        db.emit_event(
            conn,
            business_id,
            proposer_role,
            ["proposal:awaiting_human"],
            {
                "proposal_id": proposal_id,
                "title": title,
                "source": source,
                "step_kinds": kinds,
                "human_gated": [k for k in kinds if k in human_kinds],
            },
            depth=depth,
        )
        return {
            "proposal_id": proposal_id,
            "status": PROPOSAL_AWAITING_HUMAN,
            "reject_reason": None,
            "mission_id": None,
        }

    proposal_id = _insert_proposal(
        conn, business_id, source, proposer_role, title, templates,
        PROPOSAL_ACCEPTED, None,
    )
    db.emit_event(
        conn,
        business_id,
        proposer_role,
        ["proposal:accepted"],
        {
            "proposal_id": proposal_id,
            "title": title,
            "source": source,
            "step_kinds": kinds,
        },
        depth=depth,
    )
    mission_id = _create_mission_and_steps(
        conn, business_id, proposal_id, title, templates, proposer_role, depth
    )
    return {
        "proposal_id": proposal_id,
        "status": PROPOSAL_ACCEPTED,
        "reject_reason": None,
        "mission_id": mission_id,
    }


def get_proposal(conn: sqlite3.Connection, proposal_id: int) -> Optional[dict]:
    return db.row_to_dict(
        conn.execute("SELECT * FROM ops_mission_proposals WHERE id = ?", (proposal_id,)).fetchone()
    )


def approve_human_proposal(
    conn: sqlite3.Connection,
    proposal_id: int,
    gates_registry: Optional[GatesRegistry] = None,
) -> dict:
    """Owner sign-off. Re-checks cap gates in case the world changed while waiting."""
    proposal = get_proposal(conn, proposal_id)
    if proposal is None:
        raise ValueError(f"proposal {proposal_id} not found")
    if proposal["status"] != PROPOSAL_AWAITING_HUMAN:
        raise ValueError(
            f"proposal {proposal_id} is {proposal['status']}, expected {PROPOSAL_AWAITING_HUMAN}"
        )

    templates = db.loads(proposal["step_templates_json"], [])
    business_id = proposal["business_id"]
    depth = _proposal_depth(templates, 0)
    reason = _evaluate_gates(
        conn, business_id, templates, gates_registry, exclude_proposal_id=proposal_id
    )
    if reason:
        conn.execute(
            """
            UPDATE ops_mission_proposals
            SET status = ?, reject_reason = ?
            WHERE id = ?
            """,
            (PROPOSAL_REJECTED, reason, proposal_id),
        )
        db.emit_event(
            conn,
            business_id,
            proposal["proposer_role"],
            ["proposal:rejected"],
            {
                "proposal_id": proposal_id,
                "title": proposal["title"],
                "source": proposal["source"],
                "reject_reason": reason,
                "rejected_on_approve": True,
            },
            depth=depth,
        )
        return {
            "proposal_id": proposal_id,
            "status": PROPOSAL_REJECTED,
            "reject_reason": reason,
            "mission_id": None,
        }

    conn.execute(
        "UPDATE ops_mission_proposals SET status = ?, reject_reason = NULL WHERE id = ?",
        (PROPOSAL_ACCEPTED, proposal_id),
    )
    db.emit_event(
        conn,
        business_id,
        proposal["proposer_role"],
        ["proposal:accepted"],
        {
            "proposal_id": proposal_id,
            "title": proposal["title"],
            "source": proposal["source"],
            "approved_by_human": True,
        },
        depth=depth,
    )
    mission_id = _create_mission_and_steps(
        conn,
        business_id,
        proposal_id,
        proposal["title"],
        templates,
        proposal["proposer_role"],
        depth,
    )
    from core.promotion import maybe_mark_approval_policy_tested
    maybe_mark_approval_policy_tested(
        conn, business_id, [tmpl.get("step_kind") for tmpl in templates]
    )
    return {
        "proposal_id": proposal_id,
        "status": PROPOSAL_ACCEPTED,
        "reject_reason": None,
        "mission_id": mission_id,
    }


def reject_human_proposal(conn: sqlite3.Connection, proposal_id: int, reason: str) -> dict:
    proposal = get_proposal(conn, proposal_id)
    if proposal is None:
        raise ValueError(f"proposal {proposal_id} not found")
    if proposal["status"] != PROPOSAL_AWAITING_HUMAN:
        raise ValueError(
            f"proposal {proposal_id} is {proposal['status']}, expected {PROPOSAL_AWAITING_HUMAN}"
        )
    reason = reason or "rejected by owner"
    templates = db.loads(proposal["step_templates_json"], [])
    depth = _proposal_depth(templates, 0)
    conn.execute(
        """
        UPDATE ops_mission_proposals
        SET status = ?, reject_reason = ?
        WHERE id = ?
        """,
        (PROPOSAL_REJECTED, reason, proposal_id),
    )
    db.emit_event(
        conn,
        proposal["business_id"],
        proposal["proposer_role"],
        ["proposal:rejected"],
        {
            "proposal_id": proposal_id,
            "title": proposal["title"],
            "source": proposal["source"],
            "reject_reason": reason,
            "rejected_by_human": True,
        },
        depth=depth,
    )
    return {
        "proposal_id": proposal_id,
        "status": PROPOSAL_REJECTED,
        "reject_reason": reason,
        "mission_id": None,
    }
