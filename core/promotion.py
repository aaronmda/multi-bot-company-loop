"""Promotion gate: shadow_mode may be turned off only after evidence-backed proof.

promotion_gate:
  minimum_clean_runs: 5
  verification_pass_rate: 1.0
  unresolved_side_effects: 0
  rollback_tested: true
  approval_policy_tested: true
  receipt_complete: true

Autonomy is a runtime privilege, not a permanent setting. Demoting (turning
shadow_mode back on) is always allowed.
"""

from __future__ import annotations

import sqlite3
from typing import Any, Optional

from core import db

DEFAULT_GATE = {
    "minimum_clean_runs": 5,
    "verification_pass_rate": 1.0,
    "unresolved_side_effects": 0,
    "rollback_tested": True,
    "approval_policy_tested": True,
    "receipt_complete": True,
}

# Turning shadow_mode off is the promotion this gate protects.
PROTECTED_POLICY = "shadow_mode"


def _flag(value: Any) -> bool:
    if isinstance(value, dict):
        return bool(value.get("enabled", False))
    return bool(value)


def _gate(conn: sqlite3.Connection, business_id: str) -> dict:
    raw = db.get_policy(conn, business_id, "promotion_gate", DEFAULT_GATE) or {}
    gate = dict(DEFAULT_GATE)
    if isinstance(raw, dict):
        gate.update(raw)
    return gate


def _evidence(conn: sqlite3.Connection, business_id: str) -> dict:
    raw = db.get_policy(conn, business_id, "promotion_evidence", {}) or {}
    return dict(raw) if isinstance(raw, dict) else {}


def record_promotion_evidence(conn: sqlite3.Connection, business_id: str, **flags: Any) -> dict:
    ev = _evidence(conn, business_id)
    ev.update(flags)
    ev["updated_at"] = db.now_iso()
    db.set_policy(conn, business_id, "promotion_evidence", ev)
    return ev


def _iter_receipts(conn: sqlite3.Connection, business_id: str) -> list[dict]:
    rows = conn.execute(
        """
        SELECT id, step_id, status, summary, receipt_json, started_at, finished_at
        FROM ops_action_runs
        WHERE business_id = ?
        ORDER BY id ASC
        """,
        (business_id,),
    ).fetchall()
    out = []
    for row in rows:
        receipt = db.loads(row["receipt_json"], {}) or {}
        out.append(
            {
                "id": row["id"],
                "step_id": row["step_id"],
                "status": row["status"],
                "summary": row["summary"],
                "receipt": receipt,
                "finished_at": row["finished_at"],
            }
        )
    return out


def collect_stats(conn: sqlite3.Connection, business_id: str) -> dict:
    receipts = _iter_receipts(conn, business_id)
    verified_pass = 0
    verified_total = 0
    clean_runs = 0
    receipts_complete = 0
    for item in receipts:
        receipt = item["receipt"] or {}
        verification = receipt.get("verification") or {}
        checks_run = int(verification.get("checks_run") or 0)
        if item["status"] == "succeeded" and checks_run > 0:
            verified_total += 1
            if verification.get("pass"):
                verified_pass += 1
                if receipt.get("receipt_complete"):
                    clean_runs += 1
                    receipts_complete += 1
                else:
                    # Succeeded and verified but the receipt is incomplete.
                    pass
        elif receipt.get("receipt_complete") and item["status"] == "succeeded":
            receipts_complete += 1

    escalated = conn.execute(
        """
        SELECT COUNT(*) AS n FROM ops_mission_steps
        WHERE business_id = ? AND status = 'escalated'
        """,
        (business_id,),
    ).fetchone()["n"]
    failed_open = conn.execute(
        """
        SELECT COUNT(*) AS n FROM ops_missions
        WHERE business_id = ? AND status = 'failed'
        """,
        (business_id,),
    ).fetchone()["n"]
    # A failed mission that already has a succeeded diagnose_failure is resolved.
    diagnosed = conn.execute(
        """
        SELECT COUNT(DISTINCT m.id) AS n
        FROM ops_missions m
        JOIN ops_mission_steps s ON s.business_id = m.business_id
        WHERE m.business_id = ?
          AND m.status = 'failed'
          AND s.step_kind = 'diagnose_failure'
          AND s.status = 'succeeded'
        """,
        (business_id,),
    ).fetchone()["n"]
    unresolved = int(escalated) + max(0, int(failed_open) - int(diagnosed))
    pass_rate = (verified_pass / verified_total) if verified_total else 0.0
    ev = _evidence(conn, business_id)
    return {
        "clean_runs": clean_runs,
        "verified_pass": verified_pass,
        "verified_total": verified_total,
        "verification_pass_rate": pass_rate,
        "receipts_complete": receipts_complete,
        "unresolved_side_effects": unresolved,
        "escalated_steps": int(escalated),
        "rollback_tested": bool(ev.get("rollback_tested")),
        "approval_policy_tested": bool(ev.get("approval_policy_tested")),
    }


def evaluate_promotion_gate(conn: sqlite3.Connection, business_id: str) -> dict:
    gate = _gate(conn, business_id)
    stats = collect_stats(conn, business_id)
    unmet: list[str] = []

    if stats["clean_runs"] < int(gate["minimum_clean_runs"]):
        unmet.append(
            f"minimum_clean_runs: {stats['clean_runs']}/{gate['minimum_clean_runs']} "
            "(succeeded runs with passing verification and a complete receipt)"
        )
    required_rate = float(gate["verification_pass_rate"])
    if stats["verified_total"] == 0 or stats["verification_pass_rate"] + 1e-12 < required_rate:
        rate_pct = f"{stats['verification_pass_rate']*100:.0f}%"
        unmet.append(
            f"verification_pass_rate: {rate_pct} of {stats['verified_total']} verified runs "
            f"(need {required_rate*100:.0f}% with at least one verified run)"
        )
    if stats["unresolved_side_effects"] > int(gate["unresolved_side_effects"]):
        unmet.append(
            f"unresolved_side_effects: {stats['unresolved_side_effects']} "
            f"(limit {gate['unresolved_side_effects']})"
        )
    if gate.get("rollback_tested") and not stats["rollback_tested"]:
        unmet.append("rollback_tested: not recorded (use record-promotion-evidence --rollback-tested)")
    if gate.get("approval_policy_tested") and not stats["approval_policy_tested"]:
        unmet.append(
            "approval_policy_tested: no human-gated publish_post has been approved yet"
        )
    if gate.get("receipt_complete") and stats["clean_runs"] < int(gate["minimum_clean_runs"]):
        unmet.append("receipt_complete: not enough complete receipts on clean runs")

    return {
        "passed": not unmet,
        "unmet": unmet,
        "stats": stats,
        "gate": gate,
        "business_id": business_id,
    }


def is_disabling_shadow(key: str, value: Any) -> bool:
    if key != PROTECTED_POLICY:
        return False
    return not _flag(value)


def apply_policy_change(
    conn: sqlite3.Connection,
    business_id: str,
    key: str,
    value: Any,
    *,
    force: bool = False,
) -> dict:
    """Set a policy, blocking a shadow_mode off-flip that fails the promotion gate."""
    if is_disabling_shadow(key, value) and not force:
        report = evaluate_promotion_gate(conn, business_id)
        if not report["passed"]:
            return {
                "ok": False,
                "blocked": True,
                "key": key,
                "value": value,
                "reason": "promotion_gate not met; shadow_mode stays on until the routine earns autonomy",
                "promotion": report,
            }
    db.set_policy(conn, business_id, key, value)
    return {"ok": True, "blocked": False, "key": key, "value": value}


def maybe_mark_approval_policy_tested(
    conn: sqlite3.Connection,
    business_id: str,
    step_kinds: list[str],
) -> None:
    if "publish_post" in step_kinds:
        record_promotion_evidence(conn, business_id, approval_policy_tested=True)
