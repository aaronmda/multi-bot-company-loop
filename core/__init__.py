"""Autonomous Business Loop — portable core engine.

The core loop is business-agnostic. Swap an adapter (step kinds, caps,
trigger rules, reaction matrix) to run a different business in the same
database or a separate one without changing this package.
"""

from core.db import DEFAULT_DB_PATH, connect, init_db, emit_event, get_policy, set_policy

__all__ = [
    "DEFAULT_DB_PATH",
    "connect",
    "init_db",
    "emit_event",
    "get_policy",
    "set_policy",
]
