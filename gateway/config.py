"""Gateway settings, all overridable through the environment."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError as exc:  # pragma: no cover - config error path
        raise RuntimeError(f"{name} must be an integer, got {raw!r}") from exc


@dataclass(frozen=True, slots=True)
class Settings:
    primary_url: str
    backup_url: str
    hedge_delay_ms: int
    total_budget_ms: int
    max_upstream_inflight: int
    # Small safety margin so the upstream call is abandoned strictly before
    # the published budget so the response itself is not late.
    budget_guard_ms: int = 15

    def __post_init__(self) -> None:
        if self.hedge_delay_ms < 0:
            raise RuntimeError("HEDGE_DELAY_MS must be >= 0")
        if self.total_budget_ms <= 0:
            raise RuntimeError("TOTAL_BUDGET_MS must be > 0")
        if self.hedge_delay_ms >= self.total_budget_ms:
            raise RuntimeError("HEDGE_DELAY_MS must be smaller than TOTAL_BUDGET_MS")
        if self.max_upstream_inflight < 1:
            raise RuntimeError("MAX_UPSTREAM_INFLIGHT must be >= 1")

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            primary_url=os.environ.get("PRIMARY_URL", "http://primary:8001").rstrip(
                "/"
            ),
            backup_url=os.environ.get("BACKUP_URL", "http://backup:8002").rstrip("/"),
            hedge_delay_ms=_int("HEDGE_DELAY_MS", 150),
            total_budget_ms=_int("TOTAL_BUDGET_MS", 600),
            max_upstream_inflight=_int("MAX_UPSTREAM_INFLIGHT", 4),
        )
