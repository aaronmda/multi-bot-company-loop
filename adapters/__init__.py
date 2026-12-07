"""Business adapters for the Autonomous Business Loop.

Each adapter exposes BUSINESS_ID, STEP_KIND_GATES, and seed(conn).
Only these four blocks change per business: step kinds, ops_policy caps and
human-approval gates, trigger rules, and the reaction matrix.
"""

from __future__ import annotations

from typing import Optional

from adapters import bob_botwatch

ADAPTERS = {
    bob_botwatch.BUSINESS_ID: bob_botwatch,
}


def get_adapter(business_id: str):
    try:
        return ADAPTERS[business_id]
    except KeyError as exc:
        known = ", ".join(sorted(ADAPTERS)) or "(none)"
        raise ValueError(f"unknown business_id {business_id!r}. known: {known}") from exc


def seed(conn, business_id: str, *, reset: bool = False) -> None:
    from core import db

    adapter = get_adapter(business_id)
    if reset:
        db.reset_business(conn, business_id)
    adapter.seed(conn)


def gates_registry(business_id: str) -> dict:
    return dict(get_adapter(business_id).STEP_KIND_GATES)
