"""SQLite schema, connection helpers, policy accessors, and event emission.

Eight portable tables, every row keyed by business_id so multiple businesses
can share one database (or use separate files) with the same core code.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator, Optional
from zoneinfo import ZoneInfo

# Daily caps are evaluated in the owner's local day, not UTC.
LOCAL_TZ = ZoneInfo("America/Los_Angeles")

DEFAULT_DB_PATH = os.environ.get(
    "AUTONOMOUS_LOOP_DB",
    os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "loop.db"),
)

# Test hook: freeze "now" with set_now() / reset_now().
_NOW_OVERRIDE: Optional[datetime] = None


def set_now(dt: Optional[datetime]) -> None:
    """Freeze or release the engine clock (tests only). Aware datetimes required."""
    global _NOW_OVERRIDE
    if dt is not None and dt.tzinfo is None:
        raise ValueError("set_now() requires a timezone-aware datetime")
    _NOW_OVERRIDE = dt


def reset_now() -> None:
    set_now(None)


def now_utc() -> datetime:
    if _NOW_OVERRIDE is not None:
        return _NOW_OVERRIDE.astimezone(timezone.utc)
    return datetime.now(timezone.utc)


def now_iso() -> str:
    """UTC timestamp at second precision, lexicographically sortable."""
    return now_utc().strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(value: str) -> datetime:
    """Parse a timestamp produced by now_iso() or a close ISO-8601 variant."""
    if not value:
        raise ValueError("empty timestamp")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def local_day_start_iso() -> str:
    """ISO UTC instant of midnight in America/Los_Angeles for the current local day."""
    local = now_utc().astimezone(LOCAL_TZ)
    start_local = local.replace(hour=0, minute=0, second=0, microsecond=0)
    return start_local.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


def loads(value: Optional[str], default: Any = None) -> Any:
    if value is None or value == "":
        return default
    return json.loads(value)


SCHEMA = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS ops_mission_proposals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    source TEXT NOT NULL,
    proposer_role TEXT NOT NULL,
    title TEXT NOT NULL,
    step_templates_json TEXT NOT NULL,
    status TEXT NOT NULL,
    reject_reason TEXT,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ops_missions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    proposal_id INTEGER NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    finalized_at TEXT,
    FOREIGN KEY (proposal_id) REFERENCES ops_mission_proposals(id)
);

CREATE TABLE IF NOT EXISTS ops_mission_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    mission_id INTEGER NOT NULL,
    step_kind TEXT NOT NULL,
    owner_role TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL,
    reserved_at TEXT,
    output_json TEXT,
    last_error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    handoff_json TEXT,
    verify_json TEXT,
    evidence_json TEXT,
    attempt INTEGER NOT NULL DEFAULT 1,
    max_attempts INTEGER,
    FOREIGN KEY (mission_id) REFERENCES ops_missions(id)
);

CREATE TABLE IF NOT EXISTS ops_agent_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    source_role TEXT NOT NULL,
    tags_json TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    depth INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ops_policy (
    business_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (business_id, key)
);

CREATE TABLE IF NOT EXISTS ops_trigger_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    name TEXT NOT NULL,
    condition_json TEXT NOT NULL,
    proposal_template_json TEXT NOT NULL,
    cooldown_minutes INTEGER NOT NULL DEFAULT 60,
    last_fired_at TEXT,
    enabled INTEGER NOT NULL DEFAULT 1,
    UNIQUE (business_id, name)
);

CREATE TABLE IF NOT EXISTS ops_agent_reactions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    event_id INTEGER NOT NULL,
    target_role TEXT NOT NULL,
    reaction_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY (event_id) REFERENCES ops_agent_events(id)
);

CREATE TABLE IF NOT EXISTS ops_action_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    business_id TEXT NOT NULL,
    step_id INTEGER NOT NULL,
    executor TEXT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    status TEXT NOT NULL,
    summary TEXT,
    receipt_json TEXT,
    FOREIGN KEY (step_id) REFERENCES ops_mission_steps(id)
);

CREATE INDEX IF NOT EXISTS idx_proposals_business_status
    ON ops_mission_proposals (business_id, status);
CREATE INDEX IF NOT EXISTS idx_proposals_business_created
    ON ops_mission_proposals (business_id, created_at);
CREATE INDEX IF NOT EXISTS idx_missions_business_status
    ON ops_missions (business_id, status);
CREATE INDEX IF NOT EXISTS idx_steps_claim
    ON ops_mission_steps (business_id, status, owner_role, id);
CREATE INDEX IF NOT EXISTS idx_steps_mission
    ON ops_mission_steps (mission_id);
CREATE INDEX IF NOT EXISTS idx_events_business_created
    ON ops_agent_events (business_id, created_at);
CREATE INDEX IF NOT EXISTS idx_reactions_event
    ON ops_agent_reactions (event_id);
CREATE INDEX IF NOT EXISTS idx_reactions_business_status
    ON ops_agent_reactions (business_id, status);
CREATE INDEX IF NOT EXISTS idx_action_runs_step
    ON ops_action_runs (step_id);
CREATE INDEX IF NOT EXISTS idx_triggers_business
    ON ops_trigger_rules (business_id, enabled);
"""


def connect(db_path: Optional[str] = None) -> sqlite3.Connection:
    path = db_path or DEFAULT_DB_PATH
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


@contextmanager
def connection(db_path: Optional[str] = None) -> Iterator[sqlite3.Connection]:
    conn = connect(db_path)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def table_columns(conn: sqlite3.Connection, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})")}


def add_column_if_missing(
    conn: sqlite3.Connection, table: str, name: str, decl: str
) -> bool:
    """Additive migration: add a column only when it is absent. Never drops or rewrites data."""
    if name in table_columns(conn, table):
        return False
    conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
    return True


def migrate_db(conn: sqlite3.Connection) -> list[str]:
    """Apply additive schema updates to an existing database."""
    conn.executescript(SCHEMA)
    added: list[str] = []
    for table, name, decl in (
        ("ops_mission_steps", "handoff_json", "TEXT"),
        ("ops_mission_steps", "verify_json", "TEXT"),
        ("ops_mission_steps", "evidence_json", "TEXT"),
        ("ops_mission_steps", "attempt", "INTEGER NOT NULL DEFAULT 1"),
        ("ops_mission_steps", "max_attempts", "INTEGER"),
        ("ops_action_runs", "receipt_json", "TEXT"),
    ):
        if add_column_if_missing(conn, table, name, decl):
            added.append(f"{table}.{name}")
    conn.commit()
    return added


def init_db(conn: sqlite3.Connection) -> None:
    migrate_db(conn)


def row_to_dict(row: Optional[sqlite3.Row]) -> Optional[dict]:
    if row is None:
        return None
    return {k: row[k] for k in row.keys()}


def get_policy(conn: sqlite3.Connection, business_id: str, key: str, default: Any = None) -> Any:
    row = conn.execute(
        "SELECT value_json FROM ops_policy WHERE business_id = ? AND key = ?",
        (business_id, key),
    ).fetchone()
    if row is None:
        return default
    return loads(row["value_json"], default)


def set_policy(conn: sqlite3.Connection, business_id: str, key: str, value: Any) -> None:
    conn.execute(
        """
        INSERT INTO ops_policy (business_id, key, value_json, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT (business_id, key) DO UPDATE SET
            value_json = excluded.value_json,
            updated_at = excluded.updated_at
        """,
        (business_id, key, dumps(value), now_iso()),
    )


def emit_event(
    conn: sqlite3.Connection,
    business_id: str,
    source_role: str,
    tags: list[str] | str,
    payload: Optional[dict] = None,
    depth: int = 0,
) -> int:
    if isinstance(tags, str):
        tags = [tags]
    cur = conn.execute(
        """
        INSERT INTO ops_agent_events (business_id, source_role, tags_json, payload_json, depth, created_at)
        VALUES (?, ?, ?, ?, ?, ?)
        """,
        (business_id, source_role, dumps(list(tags)), dumps(payload or {}), int(depth), now_iso()),
    )
    return int(cur.lastrowid)


def event_has_tag(tags_json: str, tag: str) -> bool:
    tags = loads(tags_json, [])
    return tag in tags


def minutes_ago_iso(minutes: int) -> str:
    return (now_utc() - timedelta(minutes=minutes)).strftime("%Y-%m-%dT%H:%M:%SZ")

def fetch_recent_events(
    conn: sqlite3.Connection,
    business_id: str,
    *,
    tag: Optional[str] = None,
    within_minutes: Optional[int] = None,
    min_id: Optional[int] = None,
    limit: int = 500,
) -> list[dict]:
    sql = "SELECT * FROM ops_agent_events WHERE business_id = ?"
    params: list[Any] = [business_id]
    if min_id is not None:
        sql += " AND id > ?"
        params.append(min_id)
    if within_minutes is not None:
        sql += " AND created_at >= ?"
        params.append(minutes_ago_iso(within_minutes))
    sql += " ORDER BY id ASC LIMIT ?"
    params.append(limit)
    rows = [row_to_dict(r) for r in conn.execute(sql, params)]
    if tag:
        rows = [r for r in rows if event_has_tag(r["tags_json"], tag)]
    return rows


def reset_business(conn: sqlite3.Connection, business_id: str) -> None:
    """Delete all rows for a business_id. Schema and other businesses are left intact."""
    # Children first to satisfy foreign keys. Policy/triggers are also cleared;
    # the caller is expected to re-seed the adapter afterwards.
    conn.execute(
        """
        DELETE FROM ops_action_runs
        WHERE business_id = ? OR step_id IN (
            SELECT id FROM ops_mission_steps WHERE business_id = ?
        )
        """,
        (business_id, business_id),
    )
    conn.execute(
        """
        DELETE FROM ops_agent_reactions
        WHERE business_id = ? OR event_id IN (
            SELECT id FROM ops_agent_events WHERE business_id = ?
        )
        """,
        (business_id, business_id),
    )
    conn.execute("DELETE FROM ops_mission_steps WHERE business_id = ?", (business_id,))
    conn.execute("DELETE FROM ops_missions WHERE business_id = ?", (business_id,))
    conn.execute("DELETE FROM ops_mission_proposals WHERE business_id = ?", (business_id,))
    conn.execute("DELETE FROM ops_agent_events WHERE business_id = ?", (business_id,))
    conn.execute("DELETE FROM ops_trigger_rules WHERE business_id = ?", (business_id,))
    conn.execute("DELETE FROM ops_policy WHERE business_id = ?", (business_id,))


def upsert_trigger_rule(
    conn: sqlite3.Connection,
    business_id: str,
    name: str,
    condition: dict,
    proposal_template: dict,
    cooldown_minutes: int,
    enabled: bool = True,
    overwrite_enabled: bool = False,
) -> None:
    """Insert a trigger, or update its condition/template/cooldown.

    `enabled` is applied on insert. On conflict it is left alone unless
    overwrite_enabled=True, so a later seed cannot silently disable a
    trigger the owner has turned on.
    """
    conn.execute(
        """
        INSERT INTO ops_trigger_rules (
            business_id, name, condition_json, proposal_template_json,
            cooldown_minutes, last_fired_at, enabled
        )
        VALUES (?, ?, ?, ?, ?, NULL, ?)
        ON CONFLICT (business_id, name) DO UPDATE SET
            condition_json = excluded.condition_json,
            proposal_template_json = excluded.proposal_template_json,
            cooldown_minutes = excluded.cooldown_minutes
        """,
        (
            business_id,
            name,
            dumps(condition),
            dumps(proposal_template),
            int(cooldown_minutes),
            1 if enabled else 0,
        ),
    )
    if overwrite_enabled:
        conn.execute(
            "UPDATE ops_trigger_rules SET enabled = ? WHERE business_id = ? AND name = ?",
            (1 if enabled else 0, business_id, name),
        )


def set_trigger_enabled(conn: sqlite3.Connection, business_id: str, name: str, enabled: bool) -> bool:
    cur = conn.execute(
        "UPDATE ops_trigger_rules SET enabled = ? WHERE business_id = ? AND name = ?",
        (1 if enabled else 0, business_id, name),
    )
    return cur.rowcount > 0


def get_trigger_rule(conn: sqlite3.Connection, business_id: str, name: str) -> Optional[dict]:
    return row_to_dict(
        conn.execute(
            "SELECT * FROM ops_trigger_rules WHERE business_id = ? AND name = ?",
            (business_id, name),
        ).fetchone()
    )
