"""Business adapter: Bob (Botwatch) @your_handle robotics content engine.

business_id = bob_botwatch

Role mapping
------------
orchestrator  Adriana              — heartbeat, approvals, routing
scout         Bob (Botwatch)       — scan 4 robotics sectors
builder       Bob (Botwatch)       — draft @your_handle posts/threads
observer      Adriana              — quality & accuracy check on drafts
distributor   Bob (Botwatch)       — queue final post; publish_post is human-gated
strategist    Bob (Botwatch)       — analyze high-engagement posts & diagnose failures

Shadow mode starts ON for a 3-day shakedown: outward posts are logged, not sent.
"""

from __future__ import annotations

from typing import Optional

import sqlite3

from core import db
from core.proposal_service import count_todays_step_kind_proposals

BUSINESS_ID = "bob_botwatch"

ROLES = {
    "orchestrator": "Adriana",
    "scout": "Bob (Botwatch)",
    "builder": "Bob (Botwatch)",
    "observer": "Adriana",
    "distributor": "Bob (Botwatch)",
    "strategist": "Bob (Botwatch)",
}

STEP_KINDS = [
    "scan_robotics_news",
    "draft_post",
    "review_copy",
    "publish_post",
    "analyze_engagement",
    "diagnose_failure",
    "promote_insight",
]

ROBOTICS_SECTORS = [
    "household_chore_robots",
    "military_defense_robotics",
    "companion_robots",
    "passive_income_autonomous_fleets",
]

# Cycle-2 post rules for @your_handle drafts produced from the daily scan.
CYCLE2_POST_RULES = {
    "native_media": True,
    "no_link_in_main_post": True,
    "closing_question": True,
}

CYCLE2_DRAFT_VERIFY = [
    {"id": "has_text", "type": "required_fields", "fields": ["text"]},
    {
        "id": "no_link_in_main",
        "type": "forbidden_pattern",
        "field": "text",
        "pattern": r"https?://|\bt\.co/",
    },
    {"id": "closing_question", "type": "required_pattern", "field": "text", "pattern": r"\?"},
    {"id": "native_media", "type": "required_fields", "fields": ["media"]},
]

CYCLE2_DRAFT_CONSTRAINTS = [
    "Use native media (image or video attached to the post), not a link card",
    "Do not put a URL in the main post text",
    "End the post with a closing question",
]

POLICIES = {
    "global_kill_switch": {"enabled": False},
    "shadow_mode": {"enabled": True},
    "auto_approve": {
        "enabled": True,
        "allowed_step_kinds": [
            "scan_robotics_news",
            "draft_post",
            "review_copy",
            "analyze_engagement",
            "diagnose_failure",
            "promote_insight",
        ],
    },
    "human_gate_step_kinds": ["publish_post"],
    "daily_proposal_cap": {"limit": 12},
    "max_open_missions": {"limit": 5},
    "x_daily_quota": {"limit": 3},
    "daily_draft_cap": {"limit": 6},
    "max_reaction_depth": {"limit": 2},
    "insight_promote_threshold": {"limit": 3},
    "step_event_map": {
        "scan_robotics_news": "scan:completed",
        "draft_post": "draft:ready",
        "review_copy": "review:completed",
        "publish_post": "post:published",
        "analyze_engagement": "engagement:analyzed",
        "diagnose_failure": "failure:diagnosed",
        "promote_insight": "insight:promoted",
    },
    "reaction_matrix": [
        {
            "event_tag": "mission:failed",
            "target_role": "strategist",
            "reaction_type": "diagnose_failure",
            "step_kind": "diagnose_failure",
            "probability": 1.0,
            "cooldown_minutes": 60,
            "title": "Diagnose failed mission",
        },
        {
            "event_tag": "draft:ready",
            "target_role": "observer",
            "reaction_type": "review_copy",
            "step_kind": "review_copy",
            "probability": 1.0,
            "cooldown_minutes": 30,
            "title": "Review draft copy",
        },
        {
            "event_tag": "post:published",
            "target_role": "strategist",
            "reaction_type": "analyze_engagement",
            "step_kind": "analyze_engagement",
            "probability": 0.4,
            "cooldown_minutes": 120,
            "title": "Analyze published post engagement",
        },
    ],
    "roles": ROLES,
    "step_kinds": STEP_KINDS,
    "robotics_sectors": ROBOTICS_SECTORS,
    "retry_policy": {
        "max_attempts": 3,
        "transient_retries": 2,
        "schema_repair_retries": 1,
        "escalate_on_exhaustion": True,
        "escalate_role": "orchestrator",
    },
    "promotion_gate": {
        "minimum_clean_runs": 5,
        "verification_pass_rate": 1.0,
        "unresolved_side_effects": 0,
        "rollback_tested": True,
        "approval_policy_tested": True,
        "receipt_complete": True,
    },
    "promotion_evidence": {
        "rollback_tested": False,
        "approval_policy_tested": False,
    },
    "login_handoff": {
        "passwords_in_chat": "never",
        "on_auth_wall": "park_for_human",
        "resume_after": "authenticated_session",
    },
    "cycle2_post_rules": CYCLE2_POST_RULES,
}

TRIGGER_RULES = [
    {
        "name": "mission_failed_diagnose",
        "cooldown_minutes": 60,
        "enabled": True,
        "condition": {
            "type": "event_tag",
            "tag": "mission:failed",
            "within_minutes": 60,
        },
        "proposal_template": {
            "title": "Diagnose failed mission",
            "proposer_role": "strategist",
            "step_templates": [
                {
                    "step_kind": "diagnose_failure",
                    "owner_role": "strategist",
                    "payload": {},
                }
            ],
        },
    },
    {
        "name": "high_engagement_analyze",
        "cooldown_minutes": 120,
        "enabled": True,
        "condition": {
            "type": "high_engagement",
            "threshold": 0.05,
            "within_minutes": 120,
        },
        "proposal_template": {
            "title": "Analyze high-engagement post",
            "proposer_role": "strategist",
            "step_templates": [
                {
                    "step_kind": "analyze_engagement",
                    "owner_role": "strategist",
                    "payload": {},
                }
            ],
        },
    },
    {
        "name": "draft_ready_review",
        "cooldown_minutes": 60,
        "enabled": True,
        "condition": {
            "type": "event_tag",
            "tag": "draft:ready",
            "within_minutes": 60,
        },
        "proposal_template": {
            "title": "Review draft copy",
            "proposer_role": "observer",
            "step_templates": [
                {
                    "step_kind": "review_copy",
                    "owner_role": "observer",
                    "payload": {},
                }
            ],
        },
    },
    {
        "name": "insight_mature_promote",
        "cooldown_minutes": 240,
        "enabled": True,
        "condition": {
            "type": "insight_mature",
            "min_confirmations": 3,
            "within_minutes": 1440,
        },
        "proposal_template": {
            "title": "Promote mature insight",
            "proposer_role": "strategist",
            "step_templates": [
                {
                    "step_kind": "promote_insight",
                    "owner_role": "strategist",
                    "payload": {},
                }
            ],
        },
    },
    {
        # Built, but left disabled until the owner approves turning it on.
        "name": "daily_robotics_scan",
        "cooldown_minutes": 12 * 60,
        "enabled": False,
        "condition": {
            "type": "schedule",
            "value": "daily 06:00-09:00",
            "timezone": "America/Los_Angeles",
            "window_start": "06:00",
            "window_end": "09:00",
            "once_per_day": True,
        },
        "proposal_template": {
            "title": "Daily robotics sector scan",
            "proposer_role": "scout",
            "step_templates": [
                {
                    "step_kind": "scan_robotics_news",
                    "owner_role": "scout",
                    "payload": {
                        "sectors": ROBOTICS_SECTORS,
                        "cycle2": CYCLE2_POST_RULES,
                    },
                    "handoff": {
                        "from": "scout",
                        "to": "builder",
                        "objective": "Turn today's robotics scan into a draft @your_handle post",
                        "constraints": CYCLE2_DRAFT_CONSTRAINTS,
                        "next_gate": "draft_post",
                    },
                    "verify": [
                        {"id": "has_headlines", "type": "required_fields", "fields": ["headlines"]}
                    ],
                },
                {
                    "step_kind": "draft_post",
                    "owner_role": "builder",
                    "payload": {
                        "cycle2": CYCLE2_POST_RULES,
                        "account": "@your_handle",
                    },
                    "handoff": {
                        "from": "builder",
                        "to": "observer",
                        "objective": "Queue the cycle-2 draft for Adriana's review",
                        "constraints": CYCLE2_DRAFT_CONSTRAINTS,
                        "next_gate": "review_copy",
                    },
                    "verify": CYCLE2_DRAFT_VERIFY,
                },
            ],
        },
    },
]


def _limit(value, default: Optional[int] = None) -> Optional[int]:
    if value is None:
        return default
    if isinstance(value, dict):
        if "limit" in value:
            return int(value["limit"])
        return default
    return int(value)


def gate_publish_post(
    conn: sqlite3.Connection,
    business_id: str,
    step_template: dict,
    exclude_proposal_id: Optional[int] = None,
) -> Optional[str]:
    """Cap gate for publish_post: enforce x_daily_quota.

    shadow_mode does not reject the proposal — it tells the executor to log
    the outward action instead of posting once the (still human-gated) step
    is later claimed. The quota still applies so the shakedown stays realistic.
    """
    quota = _limit(db.get_policy(conn, business_id, "x_daily_quota", {"limit": 3}), 3)
    if quota is None:
        return None
    used = count_todays_step_kind_proposals(
        conn, business_id, "publish_post", exclude_proposal_id=exclude_proposal_id
    )
    if used >= quota:
        shadow = db.get_policy(conn, business_id, "shadow_mode", {"enabled": False})
        shadow_on = bool(shadow.get("enabled", False)) if isinstance(shadow, dict) else bool(shadow)
        mode = "shadow" if shadow_on else "live"
        return f"x_daily_quota reached ({quota}, {mode})"
    return None


def gate_draft_post(
    conn: sqlite3.Connection,
    business_id: str,
    step_template: dict,
    exclude_proposal_id: Optional[int] = None,
) -> Optional[str]:
    cap = _limit(db.get_policy(conn, business_id, "daily_draft_cap", {"limit": 6}), 6)
    if cap is None:
        return None
    used = count_todays_step_kind_proposals(
        conn, business_id, "draft_post", exclude_proposal_id=exclude_proposal_id
    )
    if used >= cap:
        return f"daily_draft_cap reached ({cap})"
    return None


STEP_KIND_GATES = {
    "publish_post": gate_publish_post,
    "draft_post": gate_draft_post,
}


# Owner-controlled keys are not overwritten on a later seed/init.
OPERATOR_OWNED_POLICIES = {"shadow_mode", "global_kill_switch", "promotion_evidence"}


def seed(conn: sqlite3.Connection) -> None:
    """Idempotently upsert policies and trigger rules for this business.

    Existing operator-owned policies (shadow_mode, kill switch, promotion
    evidence) and the enabled flag on already-inserted triggers are left
    untouched so init cannot undo a live decision.
    """
    for key, value in POLICIES.items():
        if key in OPERATOR_OWNED_POLICIES and db.get_policy(conn, BUSINESS_ID, key) is not None:
            continue
        db.set_policy(conn, BUSINESS_ID, key, value)
    for rule in TRIGGER_RULES:
        db.upsert_trigger_rule(
            conn,
            BUSINESS_ID,
            name=rule["name"],
            condition=rule["condition"],
            proposal_template=rule["proposal_template"],
            cooldown_minutes=rule["cooldown_minutes"],
            enabled=rule.get("enabled", True),
            overwrite_enabled=False,
        )
    conn.commit()
