"""Single-owner step execution: claim, complete, fail, and atomic mission finalization.

A step is only 'running' after a successful claim. Missions are marked
succeeded only when every step succeeded; any failed step fails the mission
once no siblings are still in flight.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Optional

from core import db
from core.handoff import collect_secret_keys, merge_handoff, normalize_handoff
from core.proposal_service import (
    MISSION_FAILED,
    MISSION_OPEN,
    MISSION_SUCCEEDED,
    STEP_QUEUED,
)
from core.verify import decide_retry, retry_policy, run_checks

STEP_RUNNING = "running"
STEP_SUCCEEDED = "succeeded"
STEP_FAILED = "failed"
STEP_ESCALATED = "escalated"

MISSION_ESCALATED = "escalated"

TERMINAL_STEP_STATUSES = {STEP_SUCCEEDED, STEP_FAILED, STEP_ESCALATED}
ACTIVE_STEP_STATUSES = {STEP_QUEUED, STEP_RUNNING}


def get_step(conn: sqlite3.Connection, step_id: int) -> Optional[dict]:
    return db.row_to_dict(
        conn.execute("SELECT * FROM ops_mission_steps WHERE id = ?", (step_id,)).fetchone()
    )


def get_mission(conn: sqlite3.Connection, mission_id: int) -> Optional[dict]:
    return db.row_to_dict(
        conn.execute("SELECT * FROM ops_missions WHERE id = ?", (mission_id,)).fetchone()
    )


def _step_depth(step: dict) -> int:
    payload = db.loads(step.get("payload_json"), {}) or {}
    if "_depth" in payload:
        return int(payload["_depth"])
    return int(payload.get("depth", 0) or 0)


def _step_event_tag(conn: sqlite3.Connection, business_id: str, step_kind: str) -> Optional[str]:
    mapping = db.get_policy(conn, business_id, "step_event_map", {}) or {}
    if isinstance(mapping, dict):
        return mapping.get(step_kind)
    return None


def _open_action_run(
    conn: sqlite3.Connection,
    business_id: str,
    step_id: int,
    executor: Optional[str],
) -> int:
    cur = conn.execute(
        """
        INSERT INTO ops_action_runs (
            business_id, step_id, executor, started_at, finished_at, status, summary
        )
        VALUES (?, ?, ?, ?, NULL, 'running', NULL)
        """,
        (business_id, step_id, executor, db.now_iso()),
    )
    return int(cur.lastrowid)


def _finish_open_action_run(
    conn: sqlite3.Connection,
    step_id: int,
    status: str,
    summary: Optional[str],
    receipt: Optional[dict] = None,
) -> None:
    conn.execute(
        """
        UPDATE ops_action_runs
        SET finished_at = ?, status = ?, summary = ?, receipt_json = COALESCE(?, receipt_json)
        WHERE id = (
            SELECT id FROM ops_action_runs
            WHERE step_id = ? AND status = 'running'
            ORDER BY id DESC
            LIMIT 1
        )
        """,
        (db.now_iso(), status, summary, db.dumps(receipt) if receipt is not None else None, step_id),
    )


def _step_attempt(step: dict) -> int:
    try:
        return int(step.get("attempt") or 1)
    except (TypeError, ValueError):
        return 1


def _step_max_attempts(conn: sqlite3.Connection, step: dict) -> int:
    if step.get("max_attempts") is not None:
        return int(step["max_attempts"])
    policy = retry_policy(db.get_policy(conn, step["business_id"], "retry_policy", None))
    return int(policy["max_attempts"])


def _load_verify(step: dict) -> list:
    raw = db.loads(step.get("verify_json"), []) if step.get("verify_json") else []
    if not raw:
        payload = db.loads(step.get("payload_json"), {}) or {}
        raw = payload.get("verify") or []
    return list(raw or [])


def _append_evidence(step: dict, entry: dict) -> dict:
    evidence = db.loads(step.get("evidence_json"), {}) or {}
    history = list(evidence.get("history") or [])
    history.append(entry)
    evidence["history"] = history
    evidence["latest"] = entry
    if entry.get("feedback"):
        evidence["feedback"] = entry["feedback"]
    return evidence


def _build_receipt(
    conn: sqlite3.Connection,
    step: dict,
    *,
    status: str,
    summary: Optional[str],
    output: Any,
    evidence: Optional[dict],
    verification: Optional[dict],
    handoff: Optional[dict],
) -> dict:
    shadow = db.get_policy(conn, step["business_id"], "shadow_mode", {"enabled": False})
    shadow_on = bool(shadow.get("enabled", False)) if isinstance(shadow, dict) else bool(shadow)
    artifacts = []
    if isinstance(output, dict):
        artifacts = list(output.get("artifacts") or [])
        if output.get("text") and "draft" not in artifacts and step["step_kind"] in {"draft_post", "review_copy"}:
            artifacts.append("draft_text")
        if output.get("media"):
            artifacts.append("native_media")
    verification = verification or {"pass": True, "checks": [], "checks_run": 0, "feedback": ""}
    receipt_complete = bool(verification.get("pass")) and status == STEP_SUCCEEDED
    waiting = []
    published = 0
    sent = 0
    completed = [step["step_kind"]]
    if step["step_kind"] == "publish_post":
        if status == STEP_SUCCEEDED and not shadow_on:
            published = 1
        else:
            waiting.append("publish_post" if status != STEP_SUCCEEDED else "shadow_logged_not_posted")
    receipt = {
        "step_id": step["id"],
        "mission_id": step["mission_id"],
        "step_kind": step["step_kind"],
        "owner_role": step["owner_role"],
        "executor": step["owner_role"],
        "attempt": _step_attempt(step),
        "status": status,
        "summary": summary,
        "artifacts": artifacts,
        "evidence": evidence or {},
        "verification": verification,
        "handoff": handoff,
        "completed": completed,
        "sent": sent,
        "published": published,
        "waiting_for_approval": waiting,
        "shadow": shadow_on,
        "receipt_complete": receipt_complete,
        "loop": {
            "define": (handoff or {}).get("objective") if isinstance(handoff, dict) else "",
            "observe": (verification or {}).get("feedback") or ("passed" if (verification or {}).get("pass") else ""),
            "authorize": "human_gate" if step["step_kind"] == "publish_post" else "auto",
            "explain": summary or "",
        },
    }
    return receipt


def _pass_handoff_to_next(conn: sqlite3.Connection, step: dict, packet: Optional[dict]) -> None:
    if not packet:
        return
    nxt = conn.execute(
        """
        SELECT id, owner_role, handoff_json
        FROM ops_mission_steps
        WHERE mission_id = ? AND status = ? AND id > ?
        ORDER BY id ASC
        LIMIT 1
        """,
        (step["mission_id"], STEP_QUEUED, step["id"]),
    ).fetchone()
    if nxt is None:
        return
    existing = db.loads(nxt["handoff_json"], {}) if nxt["handoff_json"] else {}
    merged = merge_handoff(
        existing,
        packet,
        default_from=step["owner_role"],
        default_to=nxt["owner_role"],
    )
    conn.execute(
        "UPDATE ops_mission_steps SET handoff_json = ?, updated_at = ? WHERE id = ?",
        (db.dumps(merged), db.now_iso(), nxt["id"]),
    )


def _requeue_step(conn: sqlite3.Connection, step: dict, evidence: dict, feedback: str) -> dict:
    next_attempt = _step_attempt(step) + 1
    now = db.now_iso()
    conn.execute(
        """
        UPDATE ops_mission_steps
        SET status = ?, reserved_at = NULL, last_error = ?, evidence_json = ?,
            attempt = ?, updated_at = ?
        WHERE id = ?
        """,
        (STEP_QUEUED, feedback, db.dumps(evidence), next_attempt, now, step["id"]),
    )
    depth = _step_depth(step)
    db.emit_event(
        conn,
        step["business_id"],
        step["owner_role"],
        ["step:retry"],
        {
            "step_id": step["id"],
            "mission_id": step["mission_id"],
            "step_kind": step["step_kind"],
            "attempt": next_attempt,
            "feedback": feedback,
            "depth": depth,
        },
        depth=depth,
    )
    return get_step(conn, step["id"])


def _escalate_step(
    conn: sqlite3.Connection,
    step: dict,
    reason: str,
    evidence: Optional[dict] = None,
    *,
    tags: Optional[list] = None,
) -> dict:
    now = db.now_iso()
    if evidence is not None:
        conn.execute(
            """
            UPDATE ops_mission_steps
            SET status = ?, last_error = ?, evidence_json = ?, updated_at = ?
            WHERE id = ?
            """,
            (STEP_ESCALATED, reason, db.dumps(evidence), now, step["id"]),
        )
    else:
        conn.execute(
            """
            UPDATE ops_mission_steps
            SET status = ?, last_error = ?, updated_at = ?
            WHERE id = ?
            """,
            (STEP_ESCALATED, reason, now, step["id"]),
        )
    depth = _step_depth(step)
    db.emit_event(
        conn,
        step["business_id"],
        step["owner_role"],
        tags or ["step:escalated"],
        {
            "step_id": step["id"],
            "mission_id": step["mission_id"],
            "step_kind": step["step_kind"],
            "reason": reason,
            "attempt": _step_attempt(step),
            "depth": depth,
        },
        depth=depth,
    )
    return get_step(conn, step["id"])


def claim_next_step(
    conn: sqlite3.Connection,
    business_id: str,
    owner_role: Optional[str] = None,
) -> Optional[dict]:
    """Atomically reserve the next queued step (FIFO by id) for one owner role.

    Sets status='running' and reserved_at=now. Returns the claimed step dict,
    or None if the queue is empty.
    """
    own_tx = not conn.in_transaction
    if own_tx:
        conn.execute("BEGIN IMMEDIATE")
    try:
        sql = """
            SELECT id
            FROM ops_mission_steps
            WHERE business_id = ? AND status = ?
        """
        params: list[Any] = [business_id, STEP_QUEUED]
        if owner_role:
            sql += " AND owner_role = ?"
            params.append(owner_role)
        sql += " ORDER BY id ASC LIMIT 1"
        row = conn.execute(sql, params).fetchone()
        if row is None:
            if own_tx:
                conn.commit()
            return None
        step_id = int(row["id"])
        now = db.now_iso()
        cur = conn.execute(
            """
            UPDATE ops_mission_steps
            SET status = ?, reserved_at = ?, updated_at = ?
            WHERE id = ? AND status = ?
            """,
            (STEP_RUNNING, now, now, step_id, STEP_QUEUED),
        )
        if cur.rowcount != 1:
            if own_tx:
                conn.commit()
            return None
        step = get_step(conn, step_id)
        _open_action_run(conn, business_id, step_id, owner_role or (step or {}).get("owner_role"))
        if own_tx:
            conn.commit()
        return step
    except Exception:
        if own_tx:
            conn.rollback()
        raise


def _emit_completion_events(
    conn: sqlite3.Connection,
    step: dict,
    output: Any,
    summary: Optional[str],
) -> None:
    depth = _step_depth(step)
    business_id = step["business_id"]
    payload = {
        "step_id": step["id"],
        "mission_id": step["mission_id"],
        "step_kind": step["step_kind"],
        "owner_role": step["owner_role"],
        "summary": summary,
        "output": output,
        "depth": depth,
    }
    shadow = db.get_policy(conn, business_id, "shadow_mode", {"enabled": False})
    if isinstance(shadow, dict):
        payload["shadow"] = bool(shadow.get("enabled", False))
    else:
        payload["shadow"] = bool(shadow)

    db.emit_event(
        conn,
        business_id,
        step["owner_role"],
        ["step:completed"],
        payload,
        depth=depth,
    )
    tag = _step_event_tag(conn, business_id, step["step_kind"])
    if tag:
        db.emit_event(
            conn,
            business_id,
            step["owner_role"],
            [tag],
            payload,
            depth=depth,
        )


def complete_step(
    conn: sqlite3.Connection,
    step_id: int,
    output: Any = None,
    summary: Optional[str] = None,
    evidence: Optional[dict] = None,
    handoff: Optional[dict] = None,
) -> dict:
    """Verify, then succeed — or retry / escalate within the configured bound.

    If the step has no verify checks, a vacuous pass is recorded (backward
    compatible) and a receipt is still written to ops_action_runs.
    """
    step = get_step(conn, step_id)
    if step is None:
        raise ValueError(f"step {step_id} not found")
    if step["status"] not in {STEP_RUNNING, STEP_QUEUED}:
        raise ValueError(f"step {step_id} is {step['status']}, cannot complete")

    output = output if output is not None else {}
    secrets = collect_secret_keys(output) + collect_secret_keys(evidence or {}) + collect_secret_keys(handoff or {})
    if secrets:
        reason = (
            "login_handoff: credentials must never be written into chat, output, "
            f"or a handoff packet (forbidden keys: {', '.join(sorted(set(secrets)))}). "
            "Park the run and let a human authenticate in the session."
        )
        ev = _append_evidence(step, {"attempt": _step_attempt(step), "kind": "secret_leak", "feedback": reason})
        receipt = _build_receipt(
            conn, step, status=STEP_ESCALATED, summary=reason,
            output=output, evidence=ev, verification={"pass": False, "checks_run": 0, "feedback": reason},
            handoff=None,
        )
        _finish_open_action_run(conn, step_id, STEP_ESCALATED, reason, receipt=receipt)
        step = _escalate_step(conn, step, reason, ev, tags=["step:escalated", "login:handoff"])
        mission = maybe_finalize_mission_if_done(conn, step["mission_id"])
        return {"step": step, "mission": mission, "verification": {"pass": False, "feedback": reason}, "retried": False, "escalated": True}

    incoming_handoff = handoff or (output.get("handoff") if isinstance(output, dict) else None)
    existing = db.loads(step.get("handoff_json"), {}) if step.get("handoff_json") else {}
    packet = merge_handoff(
        existing,
        incoming_handoff,
        default_from=step["owner_role"],
    ) if (existing or incoming_handoff) else normalize_handoff(
        incoming_handoff, default_from=step["owner_role"]
    ) if incoming_handoff else (normalize_handoff(existing, default_from=step["owner_role"]) if existing else None)

    checks = _load_verify(step)
    verification = run_checks(checks, output, evidence)
    now = db.now_iso()

    if not verification["pass"]:
        ev = _append_evidence(
            step,
            {
                "attempt": _step_attempt(step),
                "kind": "verify",
                "feedback": verification["feedback"],
                "verification": verification,
            },
        )
        policy = retry_policy(db.get_policy(conn, step["business_id"], "retry_policy", None))
        if step.get("max_attempts") is not None:
            policy["max_attempts"] = int(step["max_attempts"])
        decision = decide_retry(policy, _step_attempt(step), kind="verify")
        receipt = _build_receipt(
            conn, step, status="retry" if decision["can_retry"] else STEP_ESCALATED,
            summary=verification["feedback"], output=output, evidence=ev,
            verification=verification, handoff=packet,
        )
        _finish_open_action_run(
            conn, step_id,
            "retry" if decision["can_retry"] else STEP_ESCALATED,
            verification["feedback"],
            receipt=receipt,
        )
        # Persist the attempted output so the next try can see what failed.
        conn.execute(
            "UPDATE ops_mission_steps SET output_json = ?, handoff_json = ?, updated_at = ? WHERE id = ?",
            (db.dumps(output), db.dumps(packet) if packet else step.get("handoff_json"), now, step_id),
        )
        step = get_step(conn, step_id)
        if decision["can_retry"]:
            step = _requeue_step(conn, step, ev, verification["feedback"])
            return {"step": step, "mission": get_mission(conn, step["mission_id"]), "verification": verification, "retried": True, "escalated": False}
        step = _escalate_step(
            conn, step,
            f"Verification failed after { _step_attempt(step) } attempt(s): {verification['feedback']}",
            ev,
        )
        mission = maybe_finalize_mission_if_done(conn, step["mission_id"])
        return {"step": step, "mission": mission, "verification": verification, "retried": False, "escalated": True}

    ev = _append_evidence(
        step,
        {"attempt": _step_attempt(step), "kind": "verify", "feedback": verification.get("feedback") or "passed", "verification": verification},
    )
    conn.execute(
        """
        UPDATE ops_mission_steps
        SET status = ?, output_json = ?, last_error = NULL, updated_at = ?,
            evidence_json = ?, handoff_json = ?
        WHERE id = ?
        """,
        (STEP_SUCCEEDED, db.dumps(output), now, db.dumps(ev), db.dumps(packet) if packet else step.get("handoff_json"), step_id),
    )
    step = get_step(conn, step_id)
    receipt = _build_receipt(
        conn, step, status=STEP_SUCCEEDED, summary=summary,
        output=output, evidence=ev, verification=verification, handoff=packet,
    )
    _finish_open_action_run(conn, step_id, STEP_SUCCEEDED, summary, receipt=receipt)
    _pass_handoff_to_next(conn, step, packet)
    _emit_completion_events(conn, step, output, summary)
    mission = maybe_finalize_mission_if_done(conn, step["mission_id"])
    return {"step": step, "mission": mission, "verification": verification, "retried": False, "escalated": False, "receipt": receipt}


def fail_step(
    conn: sqlite3.Connection,
    step_id: int,
    error: str,
    *,
    cancel_queued_siblings: bool = True,
    emit_stale_tag: bool = False,
    allow_retry: bool = False,
    kind: str = "transient",
) -> dict:
    """Mark a step failed, optionally retry within bounds, then maybe finalize.

    Stale recovery should pass allow_retry=False. A live executor may pass
    allow_retry=True for a transient tool failure.
    """
    step = get_step(conn, step_id)
    if step is None:
        raise ValueError(f"step {step_id} not found")
    if step["status"] in TERMINAL_STEP_STATUSES:
        raise ValueError(f"step {step_id} is already {step['status']}")

    if allow_retry and not emit_stale_tag:
        policy = retry_policy(db.get_policy(conn, step["business_id"], "retry_policy", None))
        if step.get("max_attempts") is not None:
            policy["max_attempts"] = int(step["max_attempts"])
        decision = decide_retry(policy, _step_attempt(step), kind=kind)
        ev = _append_evidence(step, {"attempt": _step_attempt(step), "kind": kind, "feedback": error})
        if decision["can_retry"]:
            _finish_open_action_run(conn, step_id, "retry", error)
            step = _requeue_step(conn, step, ev, error)
            return {"step": step, "mission": get_mission(conn, step["mission_id"]), "retried": True, "escalated": False}

    now = db.now_iso()
    conn.execute(
        """
        UPDATE ops_mission_steps
        SET status = ?, last_error = ?, updated_at = ?
        WHERE id = ?
        """,
        (STEP_FAILED, error, now, step_id),
    )
    _finish_open_action_run(conn, step_id, STEP_FAILED, error)
    depth = _step_depth(step)
    tags = ["step:failed"]
    if emit_stale_tag:
        tags.append("step:stale_recovered")
    db.emit_event(
        conn,
        step["business_id"],
        step["owner_role"],
        tags,
        {
            "step_id": step_id,
            "mission_id": step["mission_id"],
            "step_kind": step["step_kind"],
            "error": error,
            "depth": depth,
        },
        depth=depth,
    )

    if cancel_queued_siblings:
        siblings = conn.execute(
            """
            SELECT id FROM ops_mission_steps
            WHERE mission_id = ? AND status = ? AND id != ?
            """,
            (step["mission_id"], STEP_QUEUED, step_id),
        ).fetchall()
        for sib in siblings:
            conn.execute(
                """
                UPDATE ops_mission_steps
                SET status = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (STEP_FAILED, "Cancelled: sibling step failed", now, sib["id"]),
            )

    step = get_step(conn, step_id)
    mission = maybe_finalize_mission_if_done(conn, step["mission_id"])
    return {"step": step, "mission": mission, "retried": False, "escalated": False}


def park_for_login(conn: sqlite3.Connection, step_id: int, message: Optional[str] = None) -> dict:
    """Park a step at an authentication wall. Never accept a password in chat."""
    step = get_step(conn, step_id)
    if step is None:
        raise ValueError(f"step {step_id} not found")
    reason = message or (
        "login_handoff: authentication wall reached. Hand the screen to a human, "
        "never paste a password into chat. The bot continues after the session resumes."
    )
    ev = _append_evidence(step, {"attempt": _step_attempt(step), "kind": "login_handoff", "feedback": reason})
    receipt = _build_receipt(
        conn, step, status=STEP_ESCALATED, summary=reason,
        output={}, evidence=ev,
        verification={"pass": False, "checks_run": 0, "feedback": reason},
        handoff=db.loads(step.get("handoff_json"), {}) if step.get("handoff_json") else None,
    )
    _finish_open_action_run(conn, step_id, STEP_ESCALATED, reason, receipt=receipt)
    step = _escalate_step(conn, step, reason, ev, tags=["step:escalated", "login:handoff", "step:parked"])
    mission = maybe_finalize_mission_if_done(conn, step["mission_id"])
    return {"step": step, "mission": mission, "escalated": True}


def maybe_finalize_mission_if_done(conn: sqlite3.Connection, mission_id: int) -> Optional[dict]:
    """Finalize a mission when no steps remain queued or running.

    succeeded is used ONLY if every step succeeded. Escalated steps mark the
    mission escalated; any failed step marks it failed (failed wins over
    escalated so stale recovery still trips the diagnosis path).
    """
    mission = get_mission(conn, mission_id)
    if mission is None:
        raise ValueError(f"mission {mission_id} not found")
    if mission["status"] != MISSION_OPEN:
        return mission

    steps = conn.execute(
        "SELECT id, status, payload_json FROM ops_mission_steps WHERE mission_id = ?",
        (mission_id,),
    ).fetchall()
    if not steps:
        return mission

    statuses = {row["status"] for row in steps}
    if statuses & ACTIVE_STEP_STATUSES:
        return mission

    now = db.now_iso()
    failed = any(row["status"] == STEP_FAILED for row in steps)
    escalated = any(row["status"] == STEP_ESCALATED for row in steps)
    if failed:
        new_status = MISSION_FAILED
        tag = "mission:failed"
    elif escalated:
        new_status = MISSION_ESCALATED
        tag = "mission:escalated"
    else:
        new_status = MISSION_SUCCEEDED
        tag = "mission:succeeded"
    conn.execute(
        """
        UPDATE ops_missions
        SET status = ?, finalized_at = ?
        WHERE id = ? AND status = ?
        """,
        (new_status, now, mission_id, MISSION_OPEN),
    )

    depth = 0
    first_payload = db.loads(steps[0]["payload_json"], {}) or {}
    if "_depth" in first_payload:
        depth = int(first_payload["_depth"])
    elif "depth" in first_payload:
        depth = int(first_payload.get("depth") or 0)

    db.emit_event(
        conn,
        mission["business_id"],
        "orchestrator",
        [tag],
        {
            "mission_id": mission_id,
            "proposal_id": mission["proposal_id"],
            "title": mission["title"],
            "status": new_status,
            "depth": depth,
        },
        depth=depth,
    )
    return get_mission(conn, mission_id)
