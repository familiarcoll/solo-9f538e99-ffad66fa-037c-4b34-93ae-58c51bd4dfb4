"""Bounded, priority-aware admission control for upstream replica calls.

The gateway may keep at most ``capacity`` HTTP requests in flight to the two
directory replicas.  Original (primary) requests have strict priority over
hedge (backup) requests, so a backup retry can never take the place of a
primary request that is already waiting for a slot.

Slots are represented by a unique ticket object.  Releasing a ticket is
idempotent and checked against the *currently active* ticket ids, so a late
completion can neither free a slot that now belongs to a newer request nor
double-release a slot.
"""

from __future__ import annotations

import asyncio
import heapq
import itertools
from dataclasses import dataclass
from typing import Any

PRIORITY_PRIMARY = 0
PRIORITY_HEDGE = 10


@dataclass(eq=False, slots=True)
class UpstreamSlot:
    """A single unit of upstream concurrency, owned by exactly one caller."""

    slot_id: int
    replica: str
    priority: int
    acquired_at: float


class UpstreamLimiter:
    def __init__(self, capacity: int = 4) -> None:
        if capacity < 1:
            raise ValueError("capacity must be at least 1")
        self._capacity = capacity
        self._active: dict[int, UpstreamSlot] = {}
        self._waiters: list[
            tuple[int, int, int, asyncio.Future[UpstreamSlot], UpstreamSlot]
        ] = []
        self._waiter_seq = itertools.count()
        self._slot_seq = itertools.count(1)
        self.max_active = 0
        self.total_admitted = 0
        self.total_released = 0

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def active_count(self) -> int:
        return len(self._active)

    @property
    def waiting_count(self) -> int:
        return sum(1 for *_rest, fut, _slot in self._waiters if not fut.done())

    def snapshot(self) -> dict[str, Any]:
        by_replica: dict[str, int] = {}
        for slot in self._active.values():
            by_replica[slot.replica] = by_replica.get(slot.replica, 0) + 1
        return {
            "capacity": self._capacity,
            "active": len(self._active),
            "waiting": self.waiting_count,
            "active_by_replica": by_replica,
            "max_active": self.max_active,
            "total_admitted": self.total_admitted,
            "total_released": self.total_released,
        }

    async def acquire(
        self, replica: str, priority: int = PRIORITY_PRIMARY
    ) -> UpstreamSlot:
        """Wait for a slot, respecting primary-before-hedge priority."""

        loop = asyncio.get_running_loop()
        slot = UpstreamSlot(
            slot_id=next(self._slot_seq),
            replica=replica,
            priority=priority,
            acquired_at=loop.time(),
        )
        fut: asyncio.Future[UpstreamSlot] = loop.create_future()
        heapq.heappush(
            self._waiters,
            (priority, next(self._waiter_seq), slot.slot_id, fut, slot),
        )
        self._dispatch()

        try:
            await fut
        except asyncio.CancelledError:
            # There are two cancellation races to cover:
            #  * the waiter was still queued -> cancel its future and skip it
            #    during dispatch;
            #  * the waiter was granted in the same loop turn but the task got
            #    cancelled before resuming -> immediately give the slot back.
            if fut.done() and not fut.cancelled():
                self._release_slot(slot)
            else:
                fut.cancel()
                self._dispatch()
            raise

        # ``_dispatch`` only puts granted slots in ``_active``.  If that is not
        # true the slot was handed back by a racing cancellation and this task
        # must not touch the upstream.
        if slot.slot_id not in self._active:
            raise asyncio.CancelledError
        return slot

    def release(self, slot: UpstreamSlot | None) -> bool:
        """Return a slot.  Safe to call any number of times, from any task."""

        if slot is None:
            return False
        return self._release_slot(slot)

    def _release_slot(self, slot: UpstreamSlot) -> bool:
        # The identity check is the important part: a stale ticket whose id is
        # no longer active is ignored instead of decrementing a newer request.
        if self._active.pop(slot.slot_id, None) is None:
            return False
        self.total_released += 1
        self._dispatch()
        return True

    def _dispatch(self) -> None:
        while len(self._active) < self._capacity and self._waiters:
            _priority, _seq, _sid, fut, slot = heapq.heappop(self._waiters)
            if fut.done():
                # Cancelled (or otherwise completed) while queued.
                continue
            self._active[slot.slot_id] = slot
            self.total_admitted += 1
            self.max_active = max(self.max_active, len(self._active))
            fut.set_result(slot)

    def close_waiters(self) -> None:
        """Cancel every queued waiter, used during application shutdown."""

        while self._waiters:
            _priority, _seq, _sid, fut, _slot = heapq.heappop(self._waiters)
            if not fut.done():
                fut.cancel()
