#!/usr/bin/env python3
"""CLI for the Autonomous Business Loop — used by bots and heartbeat routines.

Examples
--------
  python3 cli.py init --business bob_botwatch
  python3 cli.py heartbeat --business bob_botwatch
  python3 cli.py status --business bob_botwatch
  python3 cli.py propose --business bob_botwatch \\
      --role scout --title "Scan robotics sectors" \\
      --steps '[{"step_kind":"scan_robotics_news","owner_role":"scout","payload":{}}]'
  python3 cli.py claim --business bob_botwatch --role scout
  python3 cli.py complete --step-id 1 --output '{"ok":true}' --summary "Done"
  python3 cli.py fail --step-id 1 --error "need another source"
  python3 cli.py approve --proposal-id 4
  python3 cli.py reject --proposal-id 4 --reason "Hold"
  python3 cli.py set-policy --business bob_botwatch \\
      --key shadow_mode --value '{"enabled":false}'
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Optional

# Allow `python3 cli.py` from any cwd.
ROOT = os.path.dirname(os.path.abspath(__file__))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from adapters import gates_registry, get_adapter, seed as seed_business  # noqa: E402
from core import db  # noqa: E402
from core import heartbeat as hb  # noqa: E402
from core import promotion  # noqa: E402
from core import proposal_service as proposals  # noqa: E402
from core import worker  # noqa: E402


def _dumps(value: Any) -> str:
    return json.dumps(value, indent=2, ensure_ascii=False, default=str)


def _parse_json_arg(raw: Optional[str], default: Any):
    if raw is None or raw == "":
        return default
    return json.loads(raw)


def _connect(args) -> "db.sqlite3.Connection":
    path = getattr(args, "db", None) or os.environ.get("AUTONOMOUS_LOOP_DB") or db.DEFAULT_DB_PATH
    conn = db.connect(path)
    db.init_db(conn)
    return conn


def _gates(business_id: str):
    return gates_registry(business_id)


def cmd_init(args) -> int:
    conn = _connect(args)
    try:
        seed_business(conn, args.business, reset=args.reset)
        adapter = get_adapter(args.business)
        print(
            _dumps(
                {
                    "ok": True,
                    "db": getattr(args, "db", None) or db.DEFAULT_DB_PATH,
                    "business_id": args.business,
                    "reset": bool(args.reset),
                    "roles": getattr(adapter, "ROLES", {}),
                    "step_kinds": getattr(adapter, "STEP_KINDS", []),
                    "shadow_mode": db.get_policy(conn, args.business, "shadow_mode"),
                    "human_gate_step_kinds": db.get_policy(conn, args.business, "human_gate_step_kinds"),
                }
            )
        )
        return 0
    finally:
        conn.close()


def cmd_heartbeat(args) -> int:
    conn = _connect(args)
    try:
        summary = hb.run_heartbeat(
            conn,
            args.business,
            gates_registry=_gates(args.business),
            stale_minutes=args.stale_minutes,
        )
        conn.commit()
        print(json.dumps(summary, ensure_ascii=False, default=str, separators=(",", ":")))
        return 0
    finally:
        conn.close()


def _recent(conn, business_id: str, limit: int = 8) -> list[dict]:
    rows = conn.execute(
        """
        SELECT id, source_role, tags_json, depth, created_at
        FROM ops_agent_events
        WHERE business_id = ?
        ORDER BY id DESC
        LIMIT ?
        """,
        (business_id, limit),
    ).fetchall()
    return [
        {
            "id": r["id"],
            "role": r["source_role"],
            "tags": db.loads(r["tags_json"], []),
            "depth": r["depth"],
            "created_at": r["created_at"],
        }
        for r in rows
    ]


def cmd_status(args) -> int:
    conn = _connect(args)
    try:
        bid = args.business
        proposals_rows = [
            db.row_to_dict(r)
            for r in conn.execute(
                """
                SELECT id, source, proposer_role, title, status, reject_reason, created_at
                FROM ops_mission_proposals
                WHERE business_id = ?
                ORDER BY id DESC
                LIMIT 20
                """,
                (bid,),
            ).fetchall()
        ]
        missions = [
            db.row_to_dict(r)
            for r in conn.execute(
                """
                SELECT id, proposal_id, title, status, created_at, finalized_at
                FROM ops_missions
                WHERE business_id = ?
                ORDER BY id DESC
                LIMIT 20
                """,
                (bid,),
            ).fetchall()
        ]
        queued = [
            db.row_to_dict(r)
            for r in conn.execute(
                """
                SELECT id, mission_id, step_kind, owner_role, status, created_at
                FROM ops_mission_steps
                WHERE business_id = ? AND status IN ('queued', 'running')
                ORDER BY id ASC
                """,
                (bid,),
            ).fetchall()
        ]
        waiting = [
            db.row_to_dict(r)
            for r in conn.execute(
                """
                SELECT id, title, proposer_role, source, created_at
                FROM ops_mission_proposals
                WHERE business_id = ? AND status = 'awaiting_human'
                ORDER BY id ASC
                """,
                (bid,),
            ).fetchall()
        ]
        summary = {
            "business_id": bid,
            "db": getattr(args, "db", None) or db.DEFAULT_DB_PATH,
            "kill_switch": db.get_policy(conn, bid, "global_kill_switch"),
            "shadow_mode": db.get_policy(conn, bid, "shadow_mode"),
            "open_missions": hb.open_mission_count(conn, bid),
            "awaiting_human_count": len(waiting),
            "awaiting_human": waiting,
            "queued_steps_by_role": hb.queued_steps_by_role(conn, bid),
            "active_steps": queued,
            "recent_proposals": proposals_rows,
            "recent_missions": missions,
            "recent_events": _recent(conn, bid),
            "wake_agents": bool(queued) or bool(waiting),
        }

        print(f"Autonomous Business Loop — {bid}")
        print(f"  db:            {summary['db']}")
        shadow = summary["shadow_mode"] or {}
        kill = summary["kill_switch"] or {}
        shadow_on = shadow.get("enabled") if isinstance(shadow, dict) else bool(shadow)
        kill_on = kill.get("enabled") if isinstance(kill, dict) else bool(kill)
        print(f"  shadow_mode:   {shadow_on}")
        print(f"  kill_switch:   {kill_on}")
        try:
            promo = promotion.evaluate_promotion_gate(conn, bid)
            summary["promotion_gate"] = promo
            mark = "PASS" if promo["passed"] else "held"
            print(f"  promotion:     {mark}  clean_runs={promo['stats']['clean_runs']}/{promo['gate']['minimum_clean_runs']}")
        except Exception as exc:
            print(f"  promotion:     (unavailable: {exc})")
        triggers = [
            {"name": r["name"], "enabled": bool(r["enabled"]), "last_fired_at": r["last_fired_at"]}
            for r in conn.execute(
                "SELECT name, enabled, last_fired_at FROM ops_trigger_rules WHERE business_id = ? ORDER BY id",
                (bid,),
            )
        ]
        summary["triggers"] = triggers
        if triggers:
            shown = ", ".join(
                f"{r['name']}={'on' if r['enabled'] else 'off'}" for r in triggers
            )
            print(f"  triggers:      {shown}")
        print(f"  open_missions: {summary['open_missions']}")
        print(f"  awaiting_human:{summary['awaiting_human_count']}")
        qmap = summary["queued_steps_by_role"] or {}
        if qmap:
            print("  queued steps:  " + ", ".join(f"{role}={n}" for role, n in qmap.items()))
        else:
            print("  queued steps:  (none)")
        if waiting:
            print("  held for the owner:")
            for row in waiting:
                print(f"    - proposal {row['id']}: {row['title']} ({row['source']})")
        if queued:
            print("  active steps:")
            for row in queued:
                print(
                    f"    - step {row['id']} [{row['status']}] "
                    f"{row['step_kind']} owner={row['owner_role']} mission={row['mission_id']}"
                )
        events = summary["recent_events"]
        if events:
            print("  recent events:")
            for ev in events:
                tags = ",".join(ev["tags"])
                print(f"    - #{ev['id']} {tags} depth={ev['depth']} {ev['created_at']}")
        print()
        print("--- JSON ---")
        print(_dumps(summary))
        return 0
    finally:
        conn.close()


def cmd_propose(args) -> int:
    conn = _connect(args)
    try:
        steps = _parse_json_arg(args.steps, None)
        if steps is None and args.step_kind:
            steps = [
                {
                    "step_kind": args.step_kind,
                    "owner_role": args.owner or args.role,
                    "payload": _parse_json_arg(args.payload, {}),
                }
            ]
        if not steps:
            print("error: provide --steps JSON or --step-kind plus --owner/--role", file=sys.stderr)
            return 2
        result = proposals.create_proposal_and_maybe_auto_approve(
            conn,
            args.business,
            source=args.source,
            proposer_role=args.role,
            title=args.title,
            step_templates=steps,
            gates_registry=_gates(args.business),
        )
        conn.commit()
        print(_dumps(result))
        return 0 if result["status"] != "rejected" else 3
    finally:
        conn.close()


def cmd_claim(args) -> int:
    conn = _connect(args)
    try:
        step = worker.claim_next_step(conn, args.business, owner_role=args.role)
        conn.commit()
        if step is None:
            print(_dumps({"claimed": False, "step": None}))
            return 0
        # Decode JSON fields for the operator.
        out = dict(step)
        out["payload"] = db.loads(step.get("payload_json"), {})
        out["handoff"] = db.loads(step.get("handoff_json"), None) if step.get("handoff_json") else None
        out["verify"] = db.loads(step.get("verify_json"), []) if step.get("verify_json") else []
        out["evidence"] = db.loads(step.get("evidence_json"), {}) if step.get("evidence_json") else {}
        print(_dumps({"claimed": True, "step": out}))
        return 0
    finally:
        conn.close()


def cmd_complete(args) -> int:
    conn = _connect(args)
    try:
        output = _parse_json_arg(args.output, {})
        evidence = _parse_json_arg(args.evidence, None)
        handoff = _parse_json_arg(args.handoff, None)
        result = worker.complete_step(
            conn, args.step_id, output=output, summary=args.summary,
            evidence=evidence, handoff=handoff,
        )
        conn.commit()
        verification = result.get("verification") or {}
        print(
            _dumps(
                {
                    "ok": not result.get("escalated"),
                    "step_id": args.step_id,
                    "step_status": (result["step"] or {}).get("status"),
                    "attempt": (result["step"] or {}).get("attempt"),
                    "retried": bool(result.get("retried")),
                    "escalated": bool(result.get("escalated")),
                    "verification": {
                        "pass": verification.get("pass"),
                        "failed": verification.get("failed"),
                        "feedback": verification.get("feedback"),
                    },
                    "mission_id": (result["step"] or {}).get("mission_id"),
                    "mission_status": (result["mission"] or {}).get("status"),
                }
            )
        )
        return 0 if not result.get("escalated") else 4
    finally:
        conn.close()


def cmd_fail(args) -> int:
    conn = _connect(args)
    try:
        result = worker.fail_step(
            conn, args.step_id, args.error,
            allow_retry=bool(args.retry), kind=args.kind,
        )
        conn.commit()
        print(
            _dumps(
                {
                    "ok": True,
                    "step_id": args.step_id,
                    "step_status": (result["step"] or {}).get("status"),
                    "mission_id": (result["step"] or {}).get("mission_id"),
                    "mission_status": (result["mission"] or {}).get("status"),
                }
            )
        )
        return 0
    finally:
        conn.close()


def cmd_approve(args) -> int:
    conn = _connect(args)
    try:
        # Look up business from the proposal so --business is optional.
        proposal = proposals.get_proposal(conn, args.proposal_id)
        if proposal is None:
            print(f"error: proposal {args.proposal_id} not found", file=sys.stderr)
            return 2
        result = proposals.approve_human_proposal(
            conn, args.proposal_id, gates_registry=_gates(proposal["business_id"])
        )
        conn.commit()
        print(_dumps(result))
        return 0 if result["status"] != "rejected" else 3
    finally:
        conn.close()


def cmd_reject(args) -> int:
    conn = _connect(args)
    try:
        result = proposals.reject_human_proposal(conn, args.proposal_id, args.reason)
        conn.commit()
        print(_dumps(result))
        return 0
    finally:
        conn.close()


def cmd_set_policy(args) -> int:
    conn = _connect(args)
    try:
        value = _parse_json_arg(args.value, args.value)
        result = promotion.apply_policy_change(
            conn, args.business, args.key, value, force=bool(getattr(args, "force", False))
        )
        conn.commit()
        result["business_id"] = args.business
        print(_dumps(result))
        return 0 if result.get("ok") else 5
    finally:
        conn.close()


def cmd_promotion_check(args) -> int:
    conn = _connect(args)
    try:
        report = promotion.evaluate_promotion_gate(conn, args.business)
        print(_dumps(report))
        return 0 if report["passed"] else 5
    finally:
        conn.close()


def cmd_record_promotion_evidence(args) -> int:
    conn = _connect(args)
    try:
        flags = {}
        if args.rollback_tested:
            flags["rollback_tested"] = True
        if args.approval_policy_tested:
            flags["approval_policy_tested"] = True
        if not flags:
            print("error: pass --rollback-tested and/or --approval-policy-tested", file=sys.stderr)
            return 2
        ev = promotion.record_promotion_evidence(conn, args.business, **flags)
        conn.commit()
        print(_dumps({"ok": True, "business_id": args.business, "promotion_evidence": ev}))
        return 0
    finally:
        conn.close()


def cmd_trigger(args) -> int:
    conn = _connect(args)
    try:
        if args.action == "list":
            rows = conn.execute(
                """
                SELECT name, enabled, cooldown_minutes, last_fired_at, condition_json
                FROM ops_trigger_rules WHERE business_id = ? ORDER BY id
                """,
                (args.business,),
            ).fetchall()
            print(_dumps([
                {
                    "name": r["name"],
                    "enabled": bool(r["enabled"]),
                    "cooldown_minutes": r["cooldown_minutes"],
                    "last_fired_at": r["last_fired_at"],
                    "condition": db.loads(r["condition_json"], {}),
                }
                for r in rows
            ]))
            return 0
        if not args.name:
            print("error: --name is required for enable/disable", file=sys.stderr)
            return 2
        ok = db.set_trigger_enabled(conn, args.business, args.name, args.action == "enable")
        conn.commit()
        if not ok:
            print(f"error: trigger {args.name!r} not found for {args.business}", file=sys.stderr)
            return 2
        rule = db.get_trigger_rule(conn, args.business, args.name)
        print(_dumps({"ok": True, "name": args.name, "enabled": bool(rule["enabled"])}))
        return 0
    finally:
        conn.close()


def cmd_park_login(args) -> int:
    conn = _connect(args)
    try:
        result = worker.park_for_login(conn, args.step_id, args.message)
        conn.commit()
        print(_dumps({
            "ok": True,
            "step_id": args.step_id,
            "step_status": (result["step"] or {}).get("status"),
            "mission_status": (result["mission"] or {}).get("status"),
            "note": "Hand the session to a human to log in. Never paste a password into chat.",
        }))
        return 0
    finally:
        conn.close()


def cmd_receipts(args) -> int:
    conn = _connect(args)
    try:
        rows = conn.execute(
            """
            SELECT id, step_id, executor, status, summary, started_at, finished_at, receipt_json
            FROM ops_action_runs
            WHERE business_id = ?
            ORDER BY id DESC
            LIMIT ?
            """,
            (args.business, args.limit),
        ).fetchall()
        print(_dumps([
            {
                "run_id": r["id"],
                "step_id": r["step_id"],
                "executor": r["executor"],
                "status": r["status"],
                "summary": r["summary"],
                "started_at": r["started_at"],
                "finished_at": r["finished_at"],
                "receipt": db.loads(r["receipt_json"], None) if r["receipt_json"] else None,
            }
            for r in rows
        ]))
        return 0
    finally:
        conn.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="autonomous-loop",
        description="Autonomous Business Loop CLI (portable core + business adapters).",
    )
    parser.add_argument(
        "--db",
        default=None,
        help="SQLite path (default: AUTONOMOUS_LOOP_DB or ./loop.db next to cli.py)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="Create schema and seed a business adapter")
    p_init.add_argument("--business", required=True)
    p_init.add_argument(
        "--reset",
        action="store_true",
        help="Wipe this business_id's rows, then re-seed policies and triggers",
    )
    p_init.set_defaults(func=cmd_init)

    p_hb = sub.add_parser("heartbeat", help="Run the control plane; print compact JSON status")
    p_hb.add_argument("--business", required=True)
    p_hb.add_argument("--stale-minutes", type=int, default=30)
    p_hb.set_defaults(func=cmd_heartbeat)

    p_st = sub.add_parser("status", help="Human-readable + JSON snapshot")
    p_st.add_argument("--business", required=True)
    p_st.set_defaults(func=cmd_status)

    p_pr = sub.add_parser("propose", help="Submit a proposal through the single entry point")
    p_pr.add_argument("--business", required=True)
    p_pr.add_argument("--role", required=True, help="proposer role, e.g. scout")
    p_pr.add_argument("--title", required=True)
    p_pr.add_argument("--source", default="manual")
    p_pr.add_argument("--steps", default=None, help="JSON list of step templates")
    p_pr.add_argument("--step-kind", default=None, help="Shorthand for a single-step proposal")
    p_pr.add_argument("--owner", default=None, help="owner_role for --step-kind (defaults to --role)")
    p_pr.add_argument("--payload", default=None, help="JSON payload for --step-kind")
    p_pr.set_defaults(func=cmd_propose)

    p_cl = sub.add_parser("claim", help="Claim the next queued step for a role")
    p_cl.add_argument("--business", required=True)
    p_cl.add_argument("--role", default=None)
    p_cl.set_defaults(func=cmd_claim)

    p_co = sub.add_parser("complete", help="Mark a claimed step succeeded")
    p_co.add_argument("--step-id", required=True, type=int)
    p_co.add_argument("--output", default="{}")
    p_co.add_argument("--summary", default=None)
    p_co.add_argument("--evidence", default=None, help="JSON evidence for verify checks")
    p_co.add_argument("--handoff", default=None, help="JSON handoff packet for the next step")
    p_co.set_defaults(func=cmd_complete)

    p_fa = sub.add_parser("fail", help="Mark a step failed")
    p_fa.add_argument("--step-id", required=True, type=int)
    p_fa.add_argument("--error", required=True)
    p_fa.add_argument("--retry", action="store_true", help="Requeue within retry_policy if attempts remain")
    p_fa.add_argument("--kind", default="transient", choices=["transient", "schema", "verify"])
    p_fa.set_defaults(func=cmd_fail)

    p_ap = sub.add_parser("approve", help="Approve a proposal held at awaiting_human")
    p_ap.add_argument("--proposal-id", required=True, type=int)
    p_ap.set_defaults(func=cmd_approve)

    p_rj = sub.add_parser("reject", help="Reject a proposal held at awaiting_human")
    p_rj.add_argument("--proposal-id", required=True, type=int)
    p_rj.add_argument("--reason", required=True)
    p_rj.set_defaults(func=cmd_reject)

    p_sp = sub.add_parser("set-policy", help="Upsert an ops_policy value (JSON)")
    p_sp.add_argument("--business", required=True)
    p_sp.add_argument("--key", required=True)
    p_sp.add_argument("--value", required=True, help="JSON value, e.g. '{\"enabled\":true}'")
    p_sp.add_argument("--force", action="store_true", help="Bypass the promotion gate (owner override)")
    p_sp.set_defaults(func=cmd_set_policy)

    p_pc = sub.add_parser("promotion-check", help="Evaluate the promotion gate for leaving shadow mode")
    p_pc.add_argument("--business", required=True)
    p_pc.set_defaults(func=cmd_promotion_check)

    p_pe = sub.add_parser("record-promotion-evidence", help="Record rollback/approval tests for the gate")
    p_pe.add_argument("--business", required=True)
    p_pe.add_argument("--rollback-tested", action="store_true")
    p_pe.add_argument("--approval-policy-tested", action="store_true")
    p_pe.set_defaults(func=cmd_record_promotion_evidence)

    p_tr = sub.add_parser("trigger", help="List, enable, or disable trigger rules")
    p_tr.add_argument("action", choices=["list", "enable", "disable"])
    p_tr.add_argument("--business", required=True)
    p_tr.add_argument("--name", default=None)
    p_tr.set_defaults(func=cmd_trigger)

    p_pl = sub.add_parser("park-login", help="Park a step at a login wall for human authentication")
    p_pl.add_argument("--step-id", required=True, type=int)
    p_pl.add_argument("--message", default=None)
    p_pl.set_defaults(func=cmd_park_login)

    p_rc = sub.add_parser("receipts", help="Show recent run receipts")
    p_rc.add_argument("--business", required=True)
    p_rc.add_argument("--limit", type=int, default=10)
    p_rc.set_defaults(func=cmd_receipts)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except json.JSONDecodeError as exc:
        print(f"error: invalid JSON: {exc}", file=sys.stderr)
        return 2
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
