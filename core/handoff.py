"""Structured handoff packets passed between steps and roles.

A packet carries state, not a transcript:

    from, to, objective, artifacts, decisions, constraints,
    open_questions, next_gate

Passwords and other secrets are never allowed in a packet or in step output.
"""

from __future__ import annotations

from typing import Any, Optional

HANDOFF_FIELDS = (
    "from",
    "to",
    "objective",
    "artifacts",
    "decisions",
    "constraints",
    "open_questions",
    "next_gate",
)

LIST_FIELDS = ("artifacts", "decisions", "constraints", "open_questions")

# Keys that must never appear in a handoff, output, or evidence payload.
SECRET_KEY_MARKERS = (
    "password",
    "passwd",
    "passphrase",
    "secret",
    "api_key",
    "apikey",
    "access_token",
    "refresh_token",
    "private_key",
    "credential",
    "session_cookie",
)


def looks_like_secret_key(key: str) -> bool:
    lowered = str(key).lower().replace("-", "_")
    return any(marker in lowered for marker in SECRET_KEY_MARKERS)


def collect_secret_keys(value: Any, found: Optional[list[str]] = None) -> list[str]:
    if found is None:
        found = []
    if isinstance(value, dict):
        for key, child in value.items():
            if looks_like_secret_key(key):
                found.append(str(key))
            collect_secret_keys(child, found)
    elif isinstance(value, list):
        for child in value:
            collect_secret_keys(child, found)
    return found


def normalize_handoff(raw: Optional[dict], *, default_from: str = "", default_to: str = "") -> dict:
    raw = dict(raw or {})
    secrets = collect_secret_keys(raw)
    if secrets:
        raise ValueError(
            "handoff packets must never contain credentials "
            f"(forbidden keys: {', '.join(secrets)}). Hand the login to a human instead."
        )
    packet = {
        "from": str(raw.get("from") or default_from or ""),
        "to": str(raw.get("to") or default_to or ""),
        "objective": str(raw.get("objective") or ""),
        "artifacts": _as_list(raw.get("artifacts")),
        "decisions": _as_list(raw.get("decisions")),
        "constraints": _as_list(raw.get("constraints")),
        "open_questions": _as_list(raw.get("open_questions")),
        "next_gate": str(raw.get("next_gate") or ""),
    }
    return packet


def merge_handoff(base: Optional[dict], incoming: Optional[dict], **defaults) -> dict:
    left = normalize_handoff(base, **{k: defaults[k] for k in ("default_from", "default_to") if k in defaults})
    right = normalize_handoff(incoming, **{k: defaults[k] for k in ("default_from", "default_to") if k in defaults})
    merged = {
        "from": right["from"] or left["from"] or defaults.get("default_from", ""),
        "to": right["to"] or left["to"] or defaults.get("default_to", ""),
        "objective": right["objective"] or left["objective"],
        "next_gate": right["next_gate"] or left["next_gate"],
    }
    for field in LIST_FIELDS:
        merged[field] = _dedupe(left[field] + right[field])
    return normalize_handoff(merged)


def _as_list(value: Any) -> list:
    if value is None or value == "":
        return []
    if isinstance(value, list):
        return [item for item in value if item is not None and item != ""]
    return [value]


def _dedupe(items: list) -> list:
    seen: set[str] = set()
    out = []
    for item in items:
        key = item if isinstance(item, str) else repr(item)
        if key in seen:
            continue
        seen.add(key)
        out.append(item)
    return out
