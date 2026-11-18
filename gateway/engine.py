"""Hedged, deadline-bounded reads against the two directory replicas.

Semantics implemented here (the whole point of the service):

1. Every query starts with the *primary* replica.
2. If the primary has not produced a complete, valid success within
   ``hedge_delay_ms`` (default 150 ms), the *backup* is queried too.
3. If the primary fails early (transport error, non-200, corrupt body), the
   backup is queried immediately instead of waiting for the hedge timer.
4. A failure on one side never ends the query while the other side is still
   running - the query waits for it.
5. The first complete, valid success wins.  The slower attempt is cancelled and
   a late reply can never change the returned result.
6. The whole query is hard-capped by ``total_budget_ms`` (default 600 ms).
   If both sides fail, or the budget expires, an error is returned; there is
   no synthetic, partial, or stale success.
7. At most ``max_upstream_inflight`` upstream HTTP requests exist at any time,
   enforced by :class:`gateway.limiter.UpstreamLimiter`.  Hedge requests queue
   at lower priority than primary requests, so a retry cannot evict a query
   that is already waiting.  Slots are released exactly once - including when
   a reply arrives late or the caller went away.
"""

from __future__ import annotations

import asyncio
import urllib.parse
from dataclasses import dataclass, field
from typing import Any

import httpx

from .config import Settings
from .limiter import PRIORITY_HEDGE, PRIORITY_PRIMARY, UpstreamLimiter

# A compact allow-list keeps caller-supplied path segments from escaping into
# arbitrary upstream URLs.
_SEGMENT_OK = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
)

PRIMARY = "primary"
BACKUP = "backup"


def valid_segment(value: str) -> bool:
    return bool(value) and len(value) <= 128 and all(ch in _SEGMENT_OK for ch in value)


def quote_segment(value: str) -> str:
    return urllib.parse.quote(value, safe="")


@dataclass(slots=True)
class Attempt:
    """One upstream call, successful or not."""

    role: str
    outcome: str = "pending"
    started_ms: float = 0.0
    slot_wait_ms: float = 0.0
    duration_ms: float = 0.0
    status_code: int | None = None
    error: str | None = None
    version: str | None = None
    finished_at: float = 0.0
    payload: dict[str, Any] | None = field(default=None, repr=False)

    def public(self) -> dict[str, Any]:
        return {
            "replica": self.role,
            "outcome": self.outcome,
            "started_after_ms": round(self.started_ms, 3),
            "slot_wait_ms": round(self.slot_wait_ms, 3),
            "duration_ms": round(self.duration_ms, 3),
            "status_code": self.status_code,
            "version": self.version,
            "error": self.error,
        }


@dataclass(slots=True)
class HedgeResult:
    ok: bool
    reason: str
    served_by: str | None
    version: str | None
    payload: dict[str, Any] | None
    attempts: list[Attempt]
    elapsed_ms: float
    hedged: bool
    hedge_launched_ms: float | None

    def public(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "reason": self.reason,
            "served_by": self.served_by,
            "version": self.version,
            "hedged": self.hedged,
            "hedge_launched_ms": (
                round(self.hedge_launched_ms, 3)
                if self.hedge_launched_ms is not None
                else None
            ),
            "elapsed_ms": round(self.elapsed_ms, 3),
            "attempts": [a.public() for a in self.attempts],
        }


class HedgeEngine:
    def __init__(
        self,
        settings: Settings,
        limiter: UpstreamLimiter,
        client: httpx.AsyncClient,
    ) -> None:
        self._settings = settings
        self._limiter = limiter
        self._client = client
        self._bases = {
            PRIMARY: settings.primary_url,
            BACKUP: settings.backup_url,
        }

    # ------------------------------------------------------------------ query
    async def execute(
        self,
        path: str,
        *,
        expected_artifact: str,
        expected_version: str | None = None,
    ) -> HedgeResult:
        loop = asyncio.get_running_loop()
        start = loop.time()
        hard_deadline = start + self._settings.total_budget_ms / 1000
        # Stop slightly short of the published budget so serialising the
        # answer does not push the client-visible latency past the cap.
        deadline = hard_deadline - self._settings.budget_guard_ms / 1000
        hedge_at = start + self._settings.hedge_delay_ms / 1000

        attempts: dict[str, Attempt] = {}
        tasks: dict[asyncio.Task[None], str] = {}
        hedge_launched_ms: float | None = None

        def launch(role: str, priority: int) -> None:
            task = asyncio.create_task(
                self._attempt(
                    role,
                    path,
                    expected_artifact,
                    expected_version,
                    deadline,
                    start,
                    priority,
                    attempts,
                )
            )
            tasks[task] = role

        launch(PRIMARY, PRIORITY_PRIMARY)

        try:
            while tasks:
                now = loop.time()
                if hedge_launched_ms is None:
                    timeout = max(0.0, min(hedge_at, deadline) - now)
                else:
                    timeout = max(0.0, deadline - now)

                done, _pending = await asyncio.wait(
                    set(tasks),
                    timeout=timeout,
                    return_when=asyncio.FIRST_COMPLETED,
                )

                finished_ok: list[str] = []
                for task in done:
                    role = tasks.pop(task)
                    task.result()  # re-raises only if _attempt itself broke
                    if attempts[role].outcome == "ok":
                        finished_ok.append(role)

                if finished_ok:
                    # First complete success wins.  Each attempt stamps
                    # ``finished_at`` when its body fully validated, so if two
                    # replies land in the same loop turn the genuinely earlier
                    # one is used - never a later reply.
                    winner = min(finished_ok, key=lambda r: attempts[r].finished_at)
                    # Cancel whatever is still running; a late reply is
                    # discarded and cannot rewrite this result.
                    await self._cancel(tasks)
                    return HedgeResult(
                        ok=True,
                        reason="primary_ok" if winner == PRIMARY else "hedge_ok",
                        served_by=winner,
                        version=attempts[winner].version,
                        payload=attempts[winner].payload,
                        attempts=self._ordered(attempts),
                        elapsed_ms=(attempts[winner].finished_at - start) * 1000,
                        hedged=hedge_launched_ms is not None,
                        hedge_launched_ms=hedge_launched_ms,
                    )

                if hedge_launched_ms is None and loop.time() < deadline:
                    # Either the hedge timer fired or the primary failed
                    # early - in both cases the backup is queried now, unless
                    # the budget is already spent.
                    hedge_launched_ms = (loop.time() - start) * 1000
                    launch(BACKUP, PRIORITY_HEDGE)

                if not tasks or loop.time() >= deadline:
                    break

            await self._cancel(tasks)
            elapsed = (loop.time() - start) * 1000
            expired = elapsed >= (deadline - start) * 1000
            return HedgeResult(
                ok=False,
                reason="deadline" if expired else "all_failed",
                served_by=None,
                version=None,
                payload=None,
                attempts=self._ordered(attempts),
                elapsed_ms=elapsed,
                hedged=hedge_launched_ms is not None,
                hedge_launched_ms=hedge_launched_ms,
            )
        finally:
            await self._cancel(tasks)

    async def _cancel(self, tasks: dict[asyncio.Task[None], str]) -> None:
        pending = [t for t in tasks if not t.done()]
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        for task in list(tasks):
            tasks.pop(task, None)

    @staticmethod
    def _ordered(attempts: dict[str, Attempt]) -> list[Attempt]:
        return [attempts[r] for r in (PRIMARY, BACKUP) if r in attempts]

    # --------------------------------------------------------------- attempts
    async def _attempt(
        self,
        role: str,
        path: str,
        expected_artifact: str,
        expected_version: str | None,
        deadline: float,
        query_start: float,
        priority: int,
        attempts: dict[str, Attempt],
    ) -> None:
        loop = asyncio.get_running_loop()
        record = Attempt(role=role)
        attempts[role] = record
        slot = None
        wait_start = loop.time()
        record.started_ms = (wait_start - query_start) * 1000
        try:
            remaining = deadline - loop.time()
            if remaining <= 0:
                record.outcome = "budget_exhausted"
                record.error = "query budget was already spent"
                return

            try:
                slot = await asyncio.wait_for(
                    self._limiter.acquire(role, priority), timeout=remaining
                )
            except TimeoutError:
                record.outcome = "budget_exhausted"
                record.slot_wait_ms = (loop.time() - wait_start) * 1000
                record.error = "no upstream slot before the query deadline"
                return

            record.slot_wait_ms = (loop.time() - wait_start) * 1000
            record.started_ms = (loop.time() - query_start) * 1000
            request_start = loop.time()

            remaining = deadline - loop.time()
            if remaining <= 0:
                record.outcome = "budget_exhausted"
                record.error = "no time left after acquiring a slot"
                return

            url = self._bases[role] + path
            try:
                response = await self._client.get(
                    url,
                    timeout=httpx.Timeout(remaining),
                    headers={"X-Hedge-Role": role},
                )
            except httpx.TimeoutException as exc:
                record.outcome = "timeout"
                record.error = f"{type(exc).__name__}: {exc}"[:400]
                return
            except httpx.HTTPError as exc:
                record.outcome = "transport_error"
                record.error = f"{type(exc).__name__}: {exc}"[:400]
                return
            finally:
                record.duration_ms = (loop.time() - request_start) * 1000

            record.status_code = response.status_code
            if response.status_code != 200:
                record.outcome = "http_error"
                detail = response.text[:200].replace("\n", " ")
                record.error = f"HTTP {response.status_code}: {detail}"
                return

            try:
                payload = response.json()
            except ValueError as exc:
                record.outcome = "invalid_response"
                record.error = f"incomplete or invalid JSON: {exc}"[:400]
                return

            problem = validate(payload, expected_artifact, expected_version)
            if problem is not None:
                record.outcome = "invalid_response"
                record.error = problem
                return

            assert isinstance(payload, dict)
            record.outcome = "ok"
            record.payload = payload
            if expected_version is not None:
                record.version = expected_version
            else:
                record.version = str(payload["versions"][0]["version"])
        except asyncio.CancelledError:
            # The winning attempt or the deadline cancelled this one.  Keep
            # the record visible in the response for observability, and never
            # let a late answer overwrite the already-chosen result.
            if record.outcome == "pending":
                record.outcome = (
                    "cancelled" if record.status_code is None else "abandoned"
                )
            if record.error is None:
                record.error = (
                    "cancelled: the other replica answered first or the "
                    "deadline expired"
                )
            raise
        finally:
            record.finished_at = loop.time()
            # Idempotent, ticket-checked release.  A late completion or a
            # double release can never free a slot owned by another request.
            self._limiter.release(slot)


def validate(
    payload: Any, expected_artifact: str, expected_version: str | None
) -> str | None:
    """Return a human-readable problem, or ``None`` if the answer is complete."""

    if not isinstance(payload, dict):
        return "answer is not a JSON object"
    if payload.get("artifact") != expected_artifact:
        return f"answer is for artifact {payload.get('artifact')!r}"

    if expected_version is not None:
        if payload.get("version") != expected_version:
            return f"answer is for version {payload.get('version')!r}"
        digest = payload.get("digest")
        if not isinstance(digest, str) or not digest:
            return "answer has no digest"
        return None

    versions = payload.get("versions")
    if not isinstance(versions, list) or not versions:
        return "answer has no versions"
    first = versions[0]
    if not isinstance(first, dict) or not isinstance(first.get("version"), str):
        return "answer has malformed version entries"
    return None
