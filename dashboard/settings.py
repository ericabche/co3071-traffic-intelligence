"""Dashboard configuration, resolved only at the dashboard boundary.

The worker's ``config.py`` also reads environment variables, but importing it
would also validate worker-only settings such as COMMIT_STRATEGY.  A dashboard
operator may legitimately run without those variables, so this module keeps
the dashboard's own small, explicit environment contract.

DSNs are stored with ``repr=False`` so an accidental ``print(settings)`` or a
Streamlit exception cannot reveal a password.
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from typing import Mapping

DEFAULT_METRICS_INTERVAL_SECONDS = 2.0
DEFAULT_REFRESH_SECONDS = 2.0
DEFAULT_RATE_WINDOW_SECONDS = 60.0
DEFAULT_CONNECT_TIMEOUT_SECONDS = 3.0
DEFAULT_STATEMENT_TIMEOUT_MS = 2000
DEFAULT_RECENT_EVENTS = 100
DEFAULT_BUCKET_INTERVAL_SECONDS = 300
DEFAULT_BUCKET_LIMIT = 288
MAX_CACHE_TTL_SECONDS = 2.0


def _env_text(environ: Mapping[str, str], name: str, default: str = "") -> str:
    value = environ.get(name)
    return default if value is None else value.strip()


def _env_float(
    environ: Mapping[str, str],
    name: str,
    default: float,
    *,
    minimum: float | None = None,
) -> float:
    raw = environ.get(name)
    if raw is None or not raw.strip():
        value = default
    else:
        try:
            value = float(raw)
        except ValueError as exc:
            raise ValueError(f"{name} must be a number, got {raw!r}") from exc
    if not math.isfinite(value):
        raise ValueError(f"{name} must be finite")
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


def _env_int(
    environ: Mapping[str, str],
    name: str,
    default: int,
    *,
    minimum: int = 1,
) -> int:
    raw = environ.get(name)
    if raw is None or not raw.strip():
        value = default
    else:
        try:
            value = int(raw)
        except ValueError as exc:
            raise ValueError(f"{name} must be an integer, got {raw!r}") from exc
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    return value


@dataclass(frozen=True)
class DashboardSettings:
    """All dashboard-only settings.

    ``stale_after_seconds`` is derived from the metrics interval exactly as the
    implementation plan requires: ``max(3 * interval, 5 seconds)``.
    """

    database_url: str = field(default="", repr=False)
    read_database_url: str = field(default="", repr=False)
    metrics_glob: str = ""
    metrics_interval_seconds: float = DEFAULT_METRICS_INTERVAL_SECONDS
    refresh_seconds: float = DEFAULT_REFRESH_SECONDS
    rate_window_seconds: float = DEFAULT_RATE_WINDOW_SECONDS
    connect_timeout_seconds: float = DEFAULT_CONNECT_TIMEOUT_SECONDS
    statement_timeout_ms: int = DEFAULT_STATEMENT_TIMEOUT_MS
    recent_event_limit: int = DEFAULT_RECENT_EVENTS
    bucket_interval_seconds: int = DEFAULT_BUCKET_INTERVAL_SECONDS
    bucket_limit: int = DEFAULT_BUCKET_LIMIT

    def __post_init__(self) -> None:
        if self.metrics_interval_seconds <= 0:
            raise ValueError("METRICS_INTERVAL_SECONDS must be > 0")
        if self.refresh_seconds <= 0:
            raise ValueError("DASHBOARD_REFRESH_SECONDS must be > 0")
        if self.rate_window_seconds <= 0:
            raise ValueError("DASHBOARD_RATE_WINDOW_SECONDS must be > 0")
        if self.connect_timeout_seconds <= 0:
            raise ValueError("DASHBOARD_CONNECT_TIMEOUT_SECONDS must be > 0")
        if self.statement_timeout_ms <= 0:
            raise ValueError("DASHBOARD_STATEMENT_TIMEOUT_MS must be > 0")
        if self.recent_event_limit <= 0:
            raise ValueError("DASHBOARD_RECENT_EVENTS must be > 0")
        if self.bucket_interval_seconds <= 0:
            raise ValueError("DASHBOARD_BUCKET_INTERVAL_SECONDS must be > 0")
        if self.bucket_limit <= 0:
            raise ValueError("DASHBOARD_BUCKET_LIMIT must be > 0")

    @property
    def stale_after_seconds(self) -> float:
        return max(3.0 * self.metrics_interval_seconds, 5.0)

    @property
    def cache_ttl_seconds(self) -> float:
        """Cache for no longer than one refresh interval, capped at 2s."""

        return min(self.refresh_seconds, MAX_CACHE_TTL_SECONDS)

    @property
    def writer_configured(self) -> bool:
        return bool(self.database_url.strip())

    @property
    def reader_configured(self) -> bool:
        return bool(self.read_database_url.strip())

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "DashboardSettings":
        env = os.environ if environ is None else environ
        return cls(
            database_url=_env_text(env, "DATABASE_URL"),
            read_database_url=_env_text(env, "READ_DATABASE_URL"),
            metrics_glob=_env_text(env, "METRICS_GLOB"),
            metrics_interval_seconds=_env_float(
                env,
                "METRICS_INTERVAL_SECONDS",
                DEFAULT_METRICS_INTERVAL_SECONDS,
                minimum=0.001,
            ),
            refresh_seconds=_env_float(
                env,
                "DASHBOARD_REFRESH_SECONDS",
                DEFAULT_REFRESH_SECONDS,
                minimum=0.001,
            ),
            rate_window_seconds=_env_float(
                env,
                "DASHBOARD_RATE_WINDOW_SECONDS",
                DEFAULT_RATE_WINDOW_SECONDS,
                minimum=0.001,
            ),
            connect_timeout_seconds=_env_float(
                env,
                "DASHBOARD_CONNECT_TIMEOUT_SECONDS",
                DEFAULT_CONNECT_TIMEOUT_SECONDS,
                minimum=0.001,
            ),
            statement_timeout_ms=_env_int(
                env,
                "DASHBOARD_STATEMENT_TIMEOUT_MS",
                DEFAULT_STATEMENT_TIMEOUT_MS,
            ),
            recent_event_limit=_env_int(
                env,
                "DASHBOARD_RECENT_EVENTS",
                DEFAULT_RECENT_EVENTS,
            ),
            bucket_interval_seconds=_env_int(
                env,
                "DASHBOARD_BUCKET_INTERVAL_SECONDS",
                DEFAULT_BUCKET_INTERVAL_SECONDS,
            ),
            bucket_limit=_env_int(
                env,
                "DASHBOARD_BUCKET_LIMIT",
                DEFAULT_BUCKET_LIMIT,
            ),
        )
