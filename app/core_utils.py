"""Pure CPU PII redaction utilities.

Intentionally contains ZERO database, Redis, or web-framework imports
(standard library only: re, json, copy) so it can be swapped directly
for a Rust/PyO3 native extension without changing API or worker code.
"""

import copy
import json
import re
from datetime import datetime, timezone
from typing import Any

_ACC_PATTERN = re.compile(r"ACC_[A-Za-z0-9_]+")
_EMAIL_PATTERN = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_SENSITIVE_NAME_KEYS = {"owner_name", "customer_name"}
_ACCOUNT_KEYS = {"from_account", "to_account"}


def _mask_account_id(value: str) -> str:
    if len(value) <= 2:
        return "****"
    suffix = value[-2:]
    if value.startswith("ACC_"):
        return f"ACC_****{suffix}"
    return f"****{suffix}"


def _mask_string(value: str) -> str:
    if _EMAIL_PATTERN.search(value):
        value = _EMAIL_PATTERN.sub("[REDACTED]", value)
    value = _ACC_PATTERN.sub(lambda m: _mask_account_id(m.group(0)), value)
    return value


def _scrub(node: Any, key: str | None = None) -> Any:
    if key in _SENSITIVE_NAME_KEYS:
        return "[REDACTED]"
    if key in _ACCOUNT_KEYS and isinstance(node, str):
        return _mask_account_id(node)

    if isinstance(node, dict):
        return {k: _scrub(v, k) for k, v in node.items()}
    if isinstance(node, list):
        return [_scrub(item) for item in node]
    if isinstance(node, str):
        return _mask_string(node)
    return node


def mask_pii(payload: dict) -> dict:
    """Deep-copy payload and mask account IDs, names, and email addresses."""
    copied = copy.deepcopy(payload)
    # Round-trip sanity check is not needed for pure dicts, keep json imported
    # for callers expecting JSON-safe masked structures.
    _ = json.dumps(copied)
    return _scrub(copied)


def format_json_log(
    service: str,
    level: str,
    event: str,
    trace_id: str | None = None,
    **kwargs: Any,
) -> str:
    """Format a lightweight structured JSON log line (stdlib only)."""
    record: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": service,
        "level": level.upper(),
        "event": event,
        "trace_id": trace_id,
    }
    record.update(kwargs)
    return json.dumps(record, default=str)
