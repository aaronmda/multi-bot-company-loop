"""Independent verification checks and a bounded retry / escalation policy.

A production loop needs five things (rari):

    TARGET      what success means
    EVIDENCE    how the result is checked
    FEEDBACK    the exact gap
    BOUND       how many retries are allowed
    ESCALATION  what happens when retries fail

The model may choose how to repair a local gap. The harness decides whether
another attempt is allowed. Verification is independent of the first answer.
"""

from __future__ import annotations

import re
from typing import Any, Optional

DEFAULT_RETRY_POLICY = {
    "max_attempts": 3,
    "transient_retries": 2,
    "schema_repair_retries": 1,
    "escalate_on_exhaustion": True,
    "escalate_role": "orchestrator",
}


def retry_policy(raw: Optional[dict]) -> dict:
    policy = dict(DEFAULT_RETRY_POLICY)
    if isinstance(raw, dict):
        policy.update({k: raw[k] for k in raw})
    policy["max_attempts"] = max(1, int(policy.get("max_attempts") or 1))
    return policy


def _dig(source: Any, field: str) -> Any:
    if source is None:
        return None
    if not field:
        return source
    current = source
    for part in str(field).split("."):
        if isinstance(current, dict) and part in current:
            current = current[part]
        else:
            return None
    return current


def _as_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return str(value)


def _present(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, (list, dict, str)) and len(value) == 0:
        return False
    return True


def run_checks(
    checks: list[dict] | None,
    output: Any,
    evidence: Optional[dict] = None,
) -> dict:
    """Run explicit verify checks against output and evidence.

    Returns {pass, checks: [{id, type, pass, message}], feedback, failed}.
    An empty check list is a no-op (vacuous pass, checks_run=0).
    """
    results = []
    for raw in checks or []:
        if not isinstance(raw, dict):
            results.append({"id": str(raw), "type": "invalid", "pass": False, "message": "check must be an object"})
            continue
        results.append(_run_one(raw, output if isinstance(output, dict) else {"value": output}, evidence or {}))
    failed = [c for c in results if not c["pass"]]
    feedback = "; ".join(c["message"] for c in failed if c.get("message")) if failed else ""
    return {
        "pass": not failed,
        "checks": results,
        "feedback": feedback,
        "failed": [c["id"] for c in failed],
        "checks_run": len(results),
    }


def _run_one(check: dict, output: dict, evidence: dict) -> dict:
    ident = str(check.get("id") or check.get("name") or check.get("type") or "check")
    typ = str(check.get("type") or "required_fields")
    field = check.get("field")
    bucket = {"output": output, "evidence": evidence}
    passed = True
    message = ""

    if typ in {"required_fields", "required_field"}:
        fields = check.get("fields") or ([field] if field else [])
        missing = []
        for name in fields:
            value = _dig(output, name)
            if not _present(value):
                value = _dig(evidence, name)
            if not _present(value):
                missing.append(name)
        passed = not missing
        message = f"missing required fields: {', '.join(missing)}" if missing else f"required fields present: {', '.join(fields)}"

    elif typ in {"forbidden_pattern", "must_not_match"}:
        pattern = check.get("pattern") or ""
        target = _as_text(_dig(output, field or "text") if field or "text" in output else _dig(evidence, field or "text"))
        flags = re.IGNORECASE if check.get("ignore_case", True) else 0
        if pattern and re.search(pattern, target, flags):
            passed = False
            message = f"{field or 'text'} matches forbidden pattern"
        else:
            message = f"{field or 'text'} has no forbidden pattern"

    elif typ in {"required_pattern", "must_match"}:
        pattern = check.get("pattern") or ""
        target = _as_text(_dig(output, field or "text") if field or "text" in output else _dig(evidence, field or "text"))
        flags = re.IGNORECASE if check.get("ignore_case", True) else 0
        if not pattern or not re.search(pattern, target, flags):
            passed = False
            message = f"{field or 'text'} is missing required pattern"
        else:
            message = f"{field or 'text'} matches required pattern"

    elif typ in {"boolean_flag", "flag_true"}:
        key = field or check.get("flag")
        value = _dig(evidence, key) if _dig(evidence, key) is not None else _dig(output, key)
        passed = bool(value) is True or value == 1 or value == "true"
        message = f"{key} is {value!r}" if passed else f"{key} is not true"

    elif typ in {"min_length"}:
        target = _as_text(_dig(output, field or "text"))
        minimum = int(check.get("min") or check.get("minimum") or 0)
        passed = len(target) >= minimum
        message = f"{field or 'text'} length {len(target)} (min {minimum})"

    elif typ in {"claim_map", "claims_have_evidence"}:
        claims = output.get("claims") or evidence.get("claims") or []
        ev_map = evidence.get("claim_evidence") or output.get("claim_evidence") or {}
        missing = []
        for claim in claims:
            key = claim if isinstance(claim, str) else (claim.get("id") or claim.get("claim"))
            if not key or not ev_map.get(key):
                missing.append(str(key or claim))
        passed = not missing
        message = "every claim has evidence" if passed else f"claims missing evidence: {', '.join(missing)}"

    elif typ in {"evidence_present"}:
        keys = check.get("fields") or ([field] if field else [])
        missing = [name for name in keys if not _present(_dig(evidence, name))]
        passed = not missing
        message = "evidence present" if passed else f"missing evidence: {', '.join(missing)}"

    else:
        passed = False
        message = f"unknown check type {typ!r}"

    return {"id": ident, "type": typ, "pass": passed, "message": message}


def decide_retry(policy: dict, attempt: int, *, kind: str = "verify") -> dict:
    """Decide whether another attempt is allowed.

    kind: 'verify' | 'schema' | 'transient'
    """
    max_attempts = int(policy.get("max_attempts") or 1)
    if kind == "transient":
        cap = min(max_attempts, int(policy.get("transient_retries") or 0) + 1)
    elif kind in {"schema", "verify"}:
        cap = min(max_attempts, int(policy.get("schema_repair_retries") or 0) + 1)
        if kind == "verify":
            cap = max_attempts
    else:
        cap = max_attempts
    can_retry = attempt < cap and attempt < max_attempts
    escalate = (not can_retry) and bool(policy.get("escalate_on_exhaustion", True))
    return {
        "can_retry": can_retry,
        "escalate": escalate,
        "attempt": attempt,
        "max_attempts": max_attempts,
        "next_attempt": attempt + 1 if can_retry else attempt,
        "kind": kind,
    }
