#!/usr/bin/env python3
"""Tests for rari-inspired upgrades: handoff, verify, retry, promotion, schedule."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from adapters import bob_botwatch
from core import db
from core import heartbeat as hb
from core import promotion
from core import proposal_service as proposals
from core import worker
from core.handoff import normalize_handoff
from core.verify import run_checks

BUSINESS = bob_botwatch.BUSINESS_ID
GATES = bob_botwatch.STEP_KIND_GATES
PT = ZoneInfo("America/Los_Angeles")


class RariUpgradeTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="autoloop-rari-")
        self.conn = db.connect(os.path.join(self._tmp.name, "loop.db"))
        db.init_db(self.conn)
        bob_botwatch.seed(self.conn)

    def tearDown(self) -> None:
        db.reset_now()
        self.conn.close()
        self._tmp.cleanup()

    def _propose(self, title, steps, role="scout"):
        return proposals.create_proposal_and_maybe_auto_approve(
            self.conn, BUSINESS, source="manual", proposer_role=role,
            title=title, step_templates=steps, gates_registry=GATES,
        )

    def test_handoff_packet_is_stored_and_passed_to_next_step(self):
        packet = {
            "from": "scout",
            "to": "builder",
            "objective": "draft from this scan",
            "artifacts": ["headlines.json"],
            "decisions": ["focus on household robots"],
            "constraints": ["no unverified claims"],
            "open_questions": ["confirm shipping date"],
            "next_gate": "draft_post",
        }
        result = self._propose(
            "Scan then draft",
            [
                {
                    "step_kind": "scan_robotics_news",
                    "owner_role": "scout",
                    "payload": {},
                    "handoff": packet,
                    "verify": [{"id": "has_headlines", "type": "required_fields", "fields": ["headlines"]}],
                },
                {"step_kind": "draft_post", "owner_role": "builder", "payload": {}},
            ],
        )
        self.assertEqual(result["status"], "accepted")
        scan = worker.claim_next_step(self.conn, BUSINESS, owner_role="scout")
        stored = db.loads(scan["handoff_json"], {})
        self.assertEqual(stored["objective"], "draft from this scan")
        self.assertEqual(stored["next_gate"], "draft_post")
        self.assertEqual(stored["constraints"], ["no unverified claims"])

        done = worker.complete_step(
            self.conn,
            scan["id"],
            output={"headlines": ["A household robot shipped today"]},
            summary="Scan complete",
            handoff={"artifacts": ["scan-notes.md"], "to": "builder"},
        )
        self.assertEqual(done["step"]["status"], "succeeded")
        nxt = worker.get_step(self.conn, scan["id"] + 1)
        inherited = db.loads(nxt["handoff_json"], {})
        self.assertEqual(inherited["from"], "scout")
        self.assertEqual(inherited["to"], "builder")
        self.assertIn("headlines.json", inherited["artifacts"])
        self.assertIn("scan-notes.md", inherited["artifacts"])
        self.assertEqual(inherited["objective"], "draft from this scan")

    def test_verify_failure_retries_then_escalates_with_evidence(self):
        result = self._propose(
            "Draft with cycle-2 checks",
            [
                {
                    "step_kind": "draft_post",
                    "owner_role": "builder",
                    "payload": {},
                    "max_attempts": 2,
                    "verify": bob_botwatch.CYCLE2_DRAFT_VERIFY,
                }
            ],
            role="builder",
        )
        self.assertEqual(result["status"], "accepted")
        step = worker.claim_next_step(self.conn, BUSINESS, owner_role="builder")
        # Missing media, contains a link, no question — should fail all extra checks.
        first = worker.complete_step(
            self.conn,
            step["id"],
            output={"text": "New humanoid news at https://example.com"},
            summary="bad draft",
        )
        self.assertTrue(first["retried"])
        self.assertFalse(first["verification"]["pass"])
        self.assertEqual(first["step"]["status"], "queued")
        self.assertEqual(int(first["step"]["attempt"]), 2)
        evidence = db.loads(first["step"]["evidence_json"], {})
        self.assertTrue(evidence["feedback"])
        self.assertEqual(len(evidence["history"]), 1)

        # A complete receipt is written even on a retry (receipt_complete is false).
        run = self.conn.execute(
            "SELECT status, receipt_json FROM ops_action_runs WHERE step_id = ? ORDER BY id DESC LIMIT 1",
            (step["id"],),
        ).fetchone()
        self.assertEqual(run["status"], "retry")
        receipt = db.loads(run["receipt_json"], {})
        self.assertFalse(receipt["verification"]["pass"])
        self.assertFalse(receipt["receipt_complete"])

        step = worker.claim_next_step(self.conn, BUSINESS, owner_role="builder")
        second = worker.complete_step(
            self.conn,
            step["id"],
            output={"text": "Still a link https://example.com and no media"},
            summary="still bad",
        )
        self.assertFalse(second["retried"])
        self.assertTrue(second["escalated"])
        self.assertEqual(second["step"]["status"], "escalated")
        self.assertEqual(second["mission"]["status"], "escalated")
        self.assertTrue(self.conn.execute(
            "SELECT id FROM ops_agent_events WHERE business_id = ? AND tags_json LIKE ?",
            (BUSINESS, "%step:escalated%"),
        ).fetchone())
        # Bound held: no third attempt was queued.
        self.assertIsNone(worker.claim_next_step(self.conn, BUSINESS, owner_role="builder"))

    def test_cycle2_passing_draft_writes_complete_receipt(self):
        result = self._propose(
            "Good cycle-2 draft",
            [
                {
                    "step_kind": "draft_post",
                    "owner_role": "builder",
                    "payload": {},
                    "verify": bob_botwatch.CYCLE2_DRAFT_VERIFY,
                }
            ],
            role="builder",
        )
        step = worker.claim_next_step(self.conn, BUSINESS, owner_role="builder")
        done = worker.complete_step(
            self.conn,
            step["id"],
            output={
                "text": "A new kitchen robot just folded laundry without being asked. Would you trust it with yours?",
                "media": [{"type": "image", "name": "folding-robot.jpg"}],
            },
            summary="Draft ready",
        )
        self.assertEqual(done["step"]["status"], "succeeded")
        self.assertTrue(done["verification"]["pass"])
        self.assertTrue(done["receipt"]["receipt_complete"])
        self.assertIn("native_media", done["receipt"]["artifacts"])
        row = self.conn.execute(
            "SELECT receipt_json, status FROM ops_action_runs WHERE step_id = ?",
            (step["id"],),
        ).fetchone()
        self.assertEqual(row["status"], "succeeded")
        self.assertTrue(db.loads(row["receipt_json"], {})["receipt_complete"])

    def test_promotion_gate_blocks_shadow_mode_off_until_earned(self):
        report = promotion.evaluate_promotion_gate(self.conn, BUSINESS)
        self.assertFalse(report["passed"])
        blocked = promotion.apply_policy_change(
            self.conn, BUSINESS, "shadow_mode", {"enabled": False}
        )
        self.assertFalse(blocked["ok"])
        self.assertTrue(blocked["blocked"])
        shadow = db.get_policy(self.conn, BUSINESS, "shadow_mode")
        self.assertTrue(shadow["enabled"])

        # Record the two explicit proofs, then produce five clean verified runs.
        promotion.record_promotion_evidence(
            self.conn, BUSINESS, rollback_tested=True, approval_policy_tested=True
        )
        verify = [{"id": "has_text", "type": "required_fields", "fields": ["text"]}]
        for i in range(5):
            result = self._propose(
                f"Clean draft {i}",
                [{"step_kind": "draft_post", "owner_role": "builder", "payload": {}, "verify": verify}],
                role="builder",
            )
            step = worker.claim_next_step(self.conn, BUSINESS, owner_role="builder")
            worker.complete_step(self.conn, step["id"], output={"text": f"hello {i}?"}, summary="ok")

        report = promotion.evaluate_promotion_gate(self.conn, BUSINESS)
        self.assertTrue(report["passed"], report["unmet"])
        allowed = promotion.apply_policy_change(
            self.conn, BUSINESS, "shadow_mode", {"enabled": False}
        )
        self.assertTrue(allowed["ok"])
        self.assertFalse(db.get_policy(self.conn, BUSINESS, "shadow_mode")["enabled"])

    def test_daily_scan_trigger_is_disabled_and_respects_6_to_9_pt_window(self):
        rule = db.get_trigger_rule(self.conn, BUSINESS, "daily_robotics_scan")
        self.assertIsNotNone(rule)
        self.assertEqual(int(rule["enabled"]), 0)
        condition = db.loads(rule["condition_json"], {})
        self.assertEqual(condition["type"], "schedule")
        self.assertEqual(condition["window_start"], "06:00")
        self.assertEqual(condition["window_end"], "09:00")

        # Inside the window, but still disabled — heartbeat must not fire it.
        db.set_now(datetime(2026, 12, 1, 7, 15, tzinfo=PT))
        fired = hb.evaluate_triggers(self.conn, BUSINESS, gates_registry=GATES)
        self.assertFalse(any(f["rule"] == "daily_robotics_scan" for f in fired), fired)

        # Enable, still inside the window — now it should propose a scan + draft.
        db.set_trigger_enabled(self.conn, BUSINESS, "daily_robotics_scan", True)
        fired = hb.evaluate_triggers(self.conn, BUSINESS, gates_registry=GATES)
        hit = [f for f in fired if f["rule"] == "daily_robotics_scan"]
        self.assertEqual(len(hit), 1, fired)
        self.assertEqual(hit[0]["status"], "accepted")
        proposal = proposals.get_proposal(self.conn, hit[0]["proposal_id"])
        templates = db.loads(proposal["step_templates_json"], [])
        kinds = [t["step_kind"] for t in templates]
        self.assertEqual(kinds, ["scan_robotics_news", "draft_post"])
        draft = templates[1]
        self.assertEqual(draft["verify"][0]["id"], "has_text")
        self.assertTrue(any("native media" in c.lower() or "Native" in c or "native" in c for c in draft["handoff"]["constraints"]))
        constraints = " ".join(draft["handoff"]["constraints"]).lower()
        self.assertIn("url", constraints)
        self.assertIn("closing question", constraints)

        # once_per_day: a second heartbeat in the same window must not fire again.
        fired_again = hb.evaluate_triggers(self.conn, BUSINESS, gates_registry=GATES)
        self.assertFalse(any(f["rule"] == "daily_robotics_scan" for f in fired_again), fired_again)

        # Outside the window (10 AM PT) it stays quiet even if we clear last_fired.
        self.conn.execute(
            "UPDATE ops_trigger_rules SET last_fired_at = NULL WHERE business_id = ? AND name = ?",
            (BUSINESS, "daily_robotics_scan"),
        )
        db.set_now(datetime(2026, 12, 1, 10, 0, tzinfo=PT))
        fired_late = hb.evaluate_triggers(self.conn, BUSINESS, gates_registry=GATES)
        self.assertFalse(any(f["rule"] == "daily_robotics_scan" for f in fired_late), fired_late)

        # 5:59 AM is also outside.
        db.set_now(datetime(2026, 12, 2, 5, 59, tzinfo=PT))
        fired_early = hb.evaluate_triggers(self.conn, BUSINESS, gates_registry=GATES)
        self.assertFalse(any(f["rule"] == "daily_robotics_scan" for f in fired_early), fired_early)

    def test_login_handoff_rejects_passwords_and_parks_the_step(self):
        with self.assertRaises(ValueError):
            normalize_handoff({"from": "scout", "to": "builder", "password": "hunter2"})

        result = self._propose(
            "Scan that hits a login wall",
            [{"step_kind": "scan_robotics_news", "owner_role": "scout", "payload": {}}],
        )
        step = worker.claim_next_step(self.conn, BUSINESS, owner_role="scout")
        leaked = worker.complete_step(
            self.conn, step["id"],
            output={"headlines": [], "api_key": "sk-live-xxx"},
            summary="oops",
        )
        self.assertTrue(leaked["escalated"])
        self.assertEqual(leaked["step"]["status"], "escalated")
        self.assertIn("login_handoff", leaked["step"]["last_error"])

        result = self._propose(
            "Park for human auth",
            [{"step_kind": "scan_robotics_news", "owner_role": "scout", "payload": {}}],
        )
        step = worker.claim_next_step(self.conn, BUSINESS, owner_role="scout")
        parked = worker.park_for_login(self.conn, step["id"])
        self.assertEqual(parked["step"]["status"], "escalated")
        tags = [
            db.loads(r["tags_json"], [])
            for r in self.conn.execute(
                "SELECT tags_json FROM ops_agent_events WHERE business_id = ? ORDER BY id DESC LIMIT 5",
                (BUSINESS,),
            )
        ]
        self.assertTrue(any("login:handoff" in t for t in tags))

    def test_human_approve_of_publish_marks_approval_policy_tested(self):
        ev = db.get_policy(self.conn, BUSINESS, "promotion_evidence")
        self.assertFalse(ev["approval_policy_tested"])
        result = self._propose(
            "Queue a post",
            [{"step_kind": "publish_post", "owner_role": "distributor", "payload": {"text": "hi"}}],
            role="distributor",
        )
        self.assertEqual(result["status"], "awaiting_human")
        proposals.approve_human_proposal(self.conn, result["proposal_id"], gates_registry=GATES)
        ev = db.get_policy(self.conn, BUSINESS, "promotion_evidence")
        self.assertTrue(ev["approval_policy_tested"])

    def test_verify_helpers_for_cycle2_rules(self):
        checks = bob_botwatch.CYCLE2_DRAFT_VERIFY
        bad = run_checks(checks, {"text": "Read this https://x.com/foo"}, {})
        self.assertFalse(bad["pass"])
        self.assertIn("no_link_in_main", bad["failed"])
        self.assertIn("closing_question", bad["failed"])
        self.assertIn("native_media", bad["failed"])
        good = run_checks(
            checks,
            {
                "text": "The new rover works in the kitchen now. Would you let it cook dinner?",
                "media": [{"type": "video", "name": "rover.mp4"}],
            },
            {},
        )
        self.assertTrue(good["pass"], good)


if __name__ == "__main__":
    unittest.main()
