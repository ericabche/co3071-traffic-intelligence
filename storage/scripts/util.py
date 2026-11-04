"""Small shared helpers for the storage experiment scripts."""

from __future__ import annotations

import math
import re
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlsplit


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _dsn_parts(dsn: str) -> dict[str, str]:
    try:
        from psycopg.conninfo import conninfo_to_dict

        return {
            key: str(value)
            for key, value in conninfo_to_dict(dsn.strip()).items()
            if value is not None
        }
    except Exception:
        pass

    try:
        parsed = urlsplit(dsn.strip())
    except Exception:
        return {}

    parts: dict[str, str] = {}
    if parsed.hostname:
        parts["host"] = parsed.hostname
    if parsed.port:
        parts["port"] = str(parsed.port)
    if parsed.path.strip("/"):
        parts["dbname"] = parsed.path.strip("/")
    if parsed.username:
        parts["user"] = parsed.username
    if parsed.password:
        parts["password"] = parsed.password
    return parts


def dsn_label(dsn: str) -> str:
    """Describe an endpoint without ever returning its password."""

    if not dsn or not dsn.strip():
        return "not configured"
    parts = _dsn_parts(dsn)
    host = parts.get("host") or parts.get("hostaddr") or "configured host"
    port = parts.get("port") or "5432"
    database = parts.get("dbname") or "configured database"
    label = f"{host}:{port}/{database}"
    if parts.get("user"):
        label += f" as {parts['user']}"
    return label


def redact_text(text: str, *dsns: str) -> str:
    """Remove DSNs, passwords and URL credentials from a message."""

    secrets: set[str] = set()
    for dsn in dsns:
        if not dsn:
            continue
        secrets.add(dsn)
        password = _dsn_parts(dsn).get("password")
        if password:
            secrets.add(password)

    result = text
    for secret in sorted(secrets, key=len, reverse=True):
        if secret:
            result = result.replace(secret, "[redacted]")
    result = re.sub(r"(?i)(password\s*=\s*)[^\s;]+", r"\1[redacted]", result)
    result = re.sub(r"(?i)(://[^:/@\s]+:)[^@\s]+@", r"\1[redacted]@", result)
    return result


def safe_error(exc: BaseException, *dsns: str) -> str:
    text = str(exc).strip() or type(exc).__name__
    first_line = text.splitlines()[0]
    return f"{type(exc).__name__}: {redact_text(first_line, *dsns)}"


def percentile(values: list[float], fraction: float) -> float | None:
    """Nearest-rank percentile over a non-empty list of values."""

    if not values:
        return None
    if not 0.0 <= fraction <= 1.0:
        raise ValueError("fraction must be between 0 and 1")
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil(fraction * len(ordered)) - 1))
    return ordered[index]


def json_safe(value: Any) -> Any:
    """Convert common non-JSON values from psycopg into plain JSON values."""

    if isinstance(value, dict):
        return {str(key): json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_safe(item) for item in value]
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return str(value)
