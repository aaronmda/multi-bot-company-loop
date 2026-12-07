#!/usr/bin/env python3
"""End-to-end shadow-mode dry run for the bob_botwatch adapter.

All tests run against a temporary database. The live loop.db is never touched
here; initialize it separately with:

    python3 cli.py init --business bob_botwatch --reset
"""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from adapters import bob_botwatch
from adapters import gates_registry
from core import db
from core import heartbeat as hb
from core import proposal_service as proposals
from core import worker

BUSINESS = bob_botwatch.BUSINESS_ID
GATES = bob_botwatch.STEP_KIND_GATES


class BobLoopDryRunTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="autoloop-")
        self.db_path = os.path.join(self._tmp.name, "loop.db")
        self.conn = db.connect(self.db_path)
        db.init_db(self.conn)
        bob_botwatch.seed(self.conn)

    def tearDown(self) -> None:
        db.reset_now()
        self.conn.close()
        self._tmp.cleanup()

    # -- helpers -------------------------------------------------------------

    def _propose(self, title, steps, source="manual", role="scout"):
        return proposals.create_proposal_and_maybe_auto_approve(
            self.conn,
            BUSINESS,
            source=source,
            proposer_role=role,
            title=title,
            step_templates=steps,
            gates_registry=GATES,
        )

    def _count(self, table, where="business_id = ?", params=None):
        params = list(params or [BUSINESS])
        row = self.conn.execute(f"SELECT COUNT(*) AS n FROM {table} WHERE {where}", params).fetchone()
        return int(row["n"])

    def _steps(self, mission_id=None, status=None):
        sql = "SELECT * FROM ops_mission_steps WHERE business_id = ?"
        params = [BUSINESS]
        if mission_id is not None:
            sql += " AND mission_id = ?"
            params.append(mission_id)
        if status is not None:
            sql += " AND status = ?"
            params.append(status)
        sql += " ORDER BY id ASC"
        return [db.row_to_dict(r) for r in self.conn.execute(sql, params).fetchall()]

    def _events(self, tag=None):
        return db.fetch_recent_events(self.conn, BUSINESS, tag=tag, within_minutes=24 * 60)

    def _emit(self, tags, payload=None, depth=0, role="system"):
        return db.emit_event(self.conn, BUSINESS, role, tags, payload or {}, depth=depth)

    # -- 1. Trigger -> single entry point -> mission + steps -----------------

    def test_01_trigger_fires_creates_mission_and_steps(self):
        event_id = self._emit("draft:ready", {"draft_id": "d1"}, depth=0, role="builder")
        fired = hb.evaluate_triggers(self.conn, BUSINESS, gates_registry=GATES)
        names = [f["rule"] for f in fired]
        self.assertIn("draft_ready_review", names, fired)

        review = next(f for f in fired if f["rule"] == "draft_ready_review")
        self.assertEqual(review["status"], "accepted")
        self.assertIsNotNone(review["mission_id"])
        self.assertEqual(review["source_event_id"], event_id)

        proposal = proposals.get_proposal(self.conn, review["proposal_id"])
        self.assertEqual(proposal["status"], "accepted")
        self.assertEqual(proposal["source"], "trigger")

        steps = self._steps(mission_id=review["mission_id"])
        self.assertEqual(len(steps), 1)
        self.assertEqual(steps[0]["step_kind"], "review_copy")
        self.assertEqual(steps[0]["owner_role"], "observer")
        self.assertEqual(steps[0]["status"], "queued")

        # The matching event tags were recorded.
        accepted_tags = [e for e in self._events("proposal:accepted")]
        created_tags = [e for e in self._events("mission:created")]
        self.assertTrue(accepted_tags)
        self.assertTrue(created_tags)

    # -- 2. Human-gated publish_post stops at awaiting_human -----------------

    def test_02_publish_post_awaits_human_instead_of_auto_executing(self):
        before_steps = self._count("ops_mission_steps")
        result = self._propose(
            "Queue @your_handle post",
            [{"step_kind": "publish_post", "owner_role": "distributor", "payload": {"text": "hello"}}],
            source="manual",
            role="distributor",
        )
        self.assertEqual(result["status"], "awaiting_human")
        self.assertIsNone(result["mission_id"])
        self.assertEqual(self._count("ops_mission_steps"), before_steps)
        self.assertTrue(self._events("proposal:awaiting_human"))

        # Heartbeat must not sneak-execute the held proposal.
        summary = hb.run_heartbeat(self.conn, BUSINESS, gates_registry=GATES)
        self.assertEqual(summary["awaiting_human_count"], 1)
        self.assertEqual(self._count("ops_mission_steps"), before_steps)
        claimed = worker.claim_next_step(self.conn, BUSINESS, owner_role="distributor")
        self.assertIsNone(claimed)

        # Owner sign-off is what creates the queued step.
        approved = proposals.approve_human_proposal(
            self.conn, result["proposal_id"], gates_registry=GATES
        )
        self.assertEqual(approved["status"], "accepted")
        self.assertIsNotNone(approved["mission_id"])
        steps = self._steps(mission_id=approved["mission_id"])
        self.assertEqual(len(steps), 1)
        self.assertEqual(steps[0]["step_kind"], "publish_post")
        self.assertEqual(steps[0]["status"], "queued")

    # -- 3. Cap gate rejects immediately when the daily quota is full --------

    def test_03_cap_gate_rejects_when_daily_quota_full(self):
        template = [
            {"step_kind": "publish_post", "owner_role": "distributor", "payload": {"n": 0}}
        ]
        held = []
        for i in range(3):
            template[0]["payload"] = {"n": i}
            result = self._propose(f"Post {i+1}", template, role="distributor")
            self.assertEqual(result["status"], "awaiting_human", result)
            held.append(result["proposal_id"])

        steps_before = self._count("ops_mission_steps")
        events_before = self._count("ops_agent_events")

        rejected = self._propose("Post 4 — should be blocked", template, role="distributor")
        self.assertEqual(rejected["status"], "rejected")
        self.assertIsNotNone(rejected["reject_reason"])
        self.assertIn("x_daily_quota", rejected["reject_reason"])
        self.assertIsNone(rejected["mission_id"])

        # Zero queued steps added, reason persisted, event emitted.
        self.assertEqual(self._count("ops_mission_steps"), steps_before)
        row = proposals.get_proposal(self.conn, rejected["proposal_id"])
        self.assertEqual(row["status"], "rejected")
        self.assertEqual(row["reject_reason"], rejected["reject_reason"])

        reject_events = [
            e
            for e in self._events("proposal:rejected")
            if (db.loads(e["payload_json"], {}) or {}).get("proposal_id") == rejected["proposal_id"]
        ]
        self.assertEqual(len(reject_events), 1)
        self.assertGreater(self._count("ops_agent_events"), events_before)
        # The three held proposals are unchanged.
        for pid in held:
            self.assertEqual(proposals.get_proposal(self.conn, pid)["status"], "awaiting_human")

    # -- 4. Stale recovery -> mission failed -> strategist diagnosis ---------

    def test_04_stale_step_recovery_fails_mission_and_proposes_diagnosis(self):
        result = self._propose(
            "Scan household chore robots",
            [{"step_kind": "scan_robotics_news", "owner_role": "scout", "payload": {"sector": "household_chore_robots"}}],
            role="scout",
        )
        self.assertEqual(result["status"], "accepted")
        step = worker.claim_next_step(self.conn, BUSINESS, owner_role="scout")
        self.assertIsNotNone(step)
        self.conn.execute(
            "UPDATE ops_mission_steps SET reserved_at = ? WHERE id = ?",
            (db.minutes_ago_iso(31), step["id"]),
        )
        self.conn.commit()

        summary = hb.run_heartbeat(self.conn, BUSINESS, gates_registry=GATES)
        self.assertEqual(summary["stale_recovered"], 1)

        recovered = worker.get_step(self.conn, step["id"])
        self.assertEqual(recovered["status"], "failed")
        self.assertIn("Stale: no progress for 30 minutes", recovered["last_error"])

        mission = worker.get_mission(self.conn, step["mission_id"])
        self.assertEqual(mission["status"], "failed")
        self.assertIsNotNone(mission["finalized_at"])

        failed_events = self._events("mission:failed")
        self.assertTrue(failed_events)
        stale_events = self._events("step:stale_recovered")
        self.assertTrue(stale_events)

        # Strategist diagnosis arrived through the single entry point.
        diagnosis = [
            r
            for r in summary["reactions"]
            if r["reaction_type"] == "diagnose_failure"
        ]
        self.assertEqual(len(diagnosis), 1, summary["reactions"])
        self.assertEqual(diagnosis[0]["status"], "accepted")
        self.assertIsNotNone(diagnosis[0]["mission_id"])
        self.assertEqual(diagnosis[0]["target_role"], "strategist")

        diag_proposal = proposals.get_proposal(self.conn, diagnosis[0]["proposal_id"])
        self.assertEqual(diag_proposal["source"], "reaction")
        diag_steps = self._steps(mission_id=diagnosis[0]["mission_id"])
        self.assertEqual(len(diag_steps), 1)
        self.assertEqual(diag_steps[0]["step_kind"], "diagnose_failure")
        self.assertEqual(diag_steps[0]["status"], "queued")

        # The backup trigger must not open a second diagnosis for the same event.
        trigger_diag = [t for t in summary["trigger_results"] if t["rule"] == "mission_failed_diagnose"]
        self.assertEqual(trigger_diag, [])

    # -- 5. Reaction depth limit prevents infinite ping-pong -----------------

    def test_05_reaction_depth_limit_prevents_ping_pong(self):
        # Temporarily drop the per-type cooldown so a chain can be exercised
        # in one test without waiting an hour.
        matrix = db.get_policy(self.conn, BUSINESS, "reaction_matrix")
        for rule in matrix:
            if rule.get("event_tag") == "mission:failed":
                rule["cooldown_minutes"] = 0
        db.set_policy(self.conn, BUSINESS, "reaction_matrix", matrix)

        # Depth 0 may react (child depth becomes 1).
        ev0 = self._emit("mission:failed", {"mission_id": 100, "note": "root"}, depth=0)
        first = hb.process_reaction_queue(self.conn, BUSINESS, gates_registry=GATES)
        diag0 = [r for r in first if r["event_id"] == ev0]
        self.assertEqual(len(diag0), 1)
        self.assertEqual(diag0[0]["depth"], 1)
        self.assertEqual(diag0[0]["status"], "accepted")

        # Depth 1 may react once more (child depth becomes 2, the cap).
        ev1 = self._emit("mission:failed", {"mission_id": 101, "note": "mid"}, depth=1)
        second = hb.process_reaction_queue(self.conn, BUSINESS, gates_registry=GATES)
        diag1 = [r for r in second if r["event_id"] == ev1]
        self.assertEqual(len(diag1), 1)
        self.assertEqual(diag1[0]["depth"], 2)

        reactions_before = self._count("ops_agent_reactions")
        proposals_before = self._count("ops_mission_proposals")

        # Depth 2 is at max_reaction_depth; nothing more is enqueued.
        ev2 = self._emit("mission:failed", {"mission_id": 102, "note": "leaf"}, depth=2)
        third = hb.process_reaction_queue(self.conn, BUSINESS, gates_registry=GATES)
        diag2 = [r for r in third if r["event_id"] == ev2]
        self.assertEqual(diag2, [])
        self.assertEqual(self._count("ops_agent_reactions"), reactions_before)
        self.assertEqual(self._count("ops_mission_proposals"), proposals_before)

        # A later heartbeat must still refuse to extend the chain.
        summary = hb.run_heartbeat(self.conn, BUSINESS, gates_registry=GATES)
        reacted_ev2 = [r for r in summary["reactions"] if r.get("event_id") == ev2]
        self.assertEqual(reacted_ev2, [])

    # -- extras that lock the shakedown invariants --------------------------

    def test_draft_completion_emits_draft_ready(self):
        result = self._propose(
            "Draft a thread on humanoids",
            [{"step_kind": "draft_post", "owner_role": "builder", "payload": {}}],
            role="builder",
        )
        self.assertEqual(result["status"], "accepted")
        step = worker.claim_next_step(self.conn, BUSINESS, owner_role="builder")
        worker.complete_step(
            self.conn, step["id"], output={"text": "Humanoids landed in kitchens."}, summary="Draft ready"
        )
        ready = self._events("draft:ready")
        self.assertTrue(ready)
        # Observer review is then proposed by the reaction path.
        summary = hb.run_heartbeat(self.conn, BUSINESS, gates_registry=GATES)
        reviews = [r for r in summary["reactions"] if r["reaction_type"] == "review_copy"]
        self.assertEqual(len(reviews), 1)
        self.assertEqual(reviews[0]["status"], "accepted")

    def test_kill_switch_rejects_at_the_gate(self):
        db.set_policy(self.conn, BUSINESS, "global_kill_switch", {"enabled": True})
        before = self._count("ops_mission_steps")
        result = self._propose(
            "Should not run",
            [{"step_kind": "scan_robotics_news", "owner_role": "scout", "payload": {}}],
        )
        self.assertEqual(result["status"], "rejected")
        self.assertIn("global_kill_switch", result["reject_reason"])
        self.assertEqual(self._count("ops_mission_steps"), before)

    def test_temp_db_does_not_touch_live_loop_db(self):
        live = Path(__file__).resolve().parent.parent / "loop.db"
        # The fixture opened a temp path; the live file must not be required or written.
        self.assertTrue(self.db_path.startswith(self._tmp.name))
        self.assertNotEqual(os.path.abspath(self.db_path), os.path.abspath(str(live)))
        # gates_registry remains available for the live CLI.
        self.assertEqual(set(gates_registry(BUSINESS)), set(GATES))


if __name__ == "__main__":
    unittest.main()
