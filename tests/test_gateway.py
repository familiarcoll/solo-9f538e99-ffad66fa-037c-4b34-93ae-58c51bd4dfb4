"""Tests for the hedged artifact gateway.

The replicas always run in-process on a real loopback socket, so the tests
exercise actual HTTP latency, disconnects and concurrency.

The gateway is exercised two ways:

* :mod:`httpx` ``ASGITransport`` for fast semantic checks;
* a real ``uvicorn`` server for the disconnect/reclaim checks, because ASGI
  transports do not deliver ``http.disconnect``.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
import time
from pathlib import Path

import httpx
import pytest
import uvicorn

from gateway.app import create_app as create_gateway
from gateway.config import Settings
from replica.app import create_app as create_replica

DATA = Path(__file__).resolve().parent.parent / "data"
ARTIFACT = "checkout-api"


# --------------------------------------------------------------- test servers


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Server:
    def __init__(self, app, port: int) -> None:
        self._config = uvicorn.Config(
            app, host="127.0.0.1", port=port, log_level="warning", access_log=False
        )
        self._server = uvicorn.Server(self._config)
        self.port = port
        self.url = f"http://127.0.0.1:{port}"
        self._task: asyncio.Task | None = None

    async def __aenter__(self) -> Server:
        self._task = asyncio.create_task(self._server.serve())
        for _ in range(200):
            if self._server.started:
                return self
            await asyncio.sleep(0.01)
        raise RuntimeError(f"server on port {self.port} did not start")

    async def __aexit__(self, *exc) -> None:
        self._server.should_exit = True
        if self._task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await self._task


@pytest.fixture
async def stack():
    """Two real replicas plus a real gateway in front of them."""

    primary_port, backup_port, gateway_port = _free_port(), _free_port(), _free_port()
    primary = create_replica("primary", DATA / "primary")
    backup = create_replica("backup", DATA / "backup")
    settings = Settings(
        primary_url=f"http://127.0.0.1:{primary_port}",
        backup_url=f"http://127.0.0.1:{backup_port}",
        hedge_delay_ms=150,
        total_budget_ms=600,
        max_upstream_inflight=4,
    )
    gateway = create_gateway(settings)

    async with (
        Server(primary, primary_port),
        Server(backup, backup_port),
        Server(gateway, gateway_port),
    ):
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{gateway_port}"
        ) as http:
            yield {
                "http": http,
                "primary": f"http://127.0.0.1:{primary_port}",
                "backup": f"http://127.0.0.1:{backup_port}",
                "gateway": gateway,
                "settings": settings,
            }


@contextlib.asynccontextmanager
async def control(client: httpx.AsyncClient, url: str, **state):
    await client.post(f"{url}/control", json=state)
    try:
        yield
    finally:
        await client.post(f"{url}/control/reset")


# ------------------------------------------------------------------- fixtures


@pytest.fixture
async def engine_stack():
    """In-process replicas behind an in-process gateway (ASGI transport)."""

    primary = create_replica("primary", DATA / "primary")
    backup = create_replica("backup", DATA / "backup")
    primary_port, backup_port = _free_port(), _free_port()
    settings = Settings(
        primary_url=f"http://127.0.0.1:{primary_port}",
        backup_url=f"http://127.0.0.1:{backup_port}",
        hedge_delay_ms=150,
        total_budget_ms=600,
        max_upstream_inflight=4,
    )
    async with (
        Server(primary, primary_port) as primary_server,
        Server(backup, backup_port) as backup_server,
    ):
        gateway = create_gateway(settings)
        transport = httpx.ASGITransport(app=gateway)
        # ASGITransport does not drive the ASGI lifespan, so run it by hand.
        async with gateway.router.lifespan_context(gateway):
            async with httpx.AsyncClient(
                transport=transport, base_url="http://gateway"
            ) as http:
                async with httpx.AsyncClient() as direct:
                    yield {
                        "http": http,
                        "direct": direct,
                        "primary": primary_server.url,
                        "backup": backup_server.url,
                        "gateway": gateway,
                        "settings": settings,
                    }


# ---------------------------------------------------------------------- tests


async def test_healthy_primary_answers_without_hedging(engine_stack):
    response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    body = response.json()
    assert response.headers["x-served-by"] == "primary"
    assert body["replica"] == "primary"
    assert response.headers["x-hedged"] == "false"
    assert float(response.headers["x-elapsed-ms"]) < 150
    assert body["versions"][0]["version"] == "2.15.0-rc.3"


async def test_slow_primary_is_hedged_to_backup(engine_stack):
    async with control(engine_stack["direct"], engine_stack["primary"], delay_ms=400):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    assert response.headers["x-served-by"] == "backup"
    assert response.headers["x-hedged"] == "true"
    elapsed = float(response.headers["x-elapsed-ms"])
    assert 140 <= elapsed < 300
    assert response.json()["replica"] == "backup"


async def test_primary_failure_triggers_immediate_backup(engine_stack):
    async with control(engine_stack["direct"], engine_stack["primary"], status="fail"):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    assert response.headers["x-served-by"] == "backup"
    assert float(response.headers["x-elapsed-ms"]) < 100


async def test_corrupt_primary_body_counts_as_failure(engine_stack):
    async with control(engine_stack["direct"], engine_stack["primary"], garble=True):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    assert response.headers["x-served-by"] == "backup"


async def test_fast_primary_beats_fired_hedge(engine_stack):
    # Primary answers at ~200 ms; the hedge fires at 150 ms but the backup is
    # made slower, so the already-running primary reply wins.
    async with (
        control(engine_stack["direct"], engine_stack["primary"], delay_ms=200),
        control(engine_stack["direct"], engine_stack["backup"], delay_ms=200),
    ):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    assert response.headers["x-served-by"] == "primary"
    assert response.headers["x-hedged"] == "true"
    assert float(response.headers["x-elapsed-ms"]) < 300


async def test_hedge_wins_when_it_answers_first(engine_stack):
    # Primary is slow, backup is fast: once the hedge fires the backup reply
    # is the first complete success and must be the one reported.
    async with control(engine_stack["direct"], engine_stack["primary"], delay_ms=450):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    assert response.headers["x-served-by"] == "backup"
    assert float(response.headers["x-elapsed-ms"]) < 250


async def test_one_side_failing_does_not_end_the_query(engine_stack):
    # Backup fails immediately, primary takes 300 ms: the query must wait for
    # the primary instead of returning a failure.
    async with (
        control(engine_stack["direct"], engine_stack["primary"], delay_ms=300),
        control(engine_stack["direct"], engine_stack["backup"], status="fail"),
    ):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    assert response.headers["x-served-by"] == "primary"


async def test_both_fail_returns_error_never_fake_success(engine_stack):
    async with (
        control(engine_stack["direct"], engine_stack["primary"], status="fail"),
        control(engine_stack["direct"], engine_stack["backup"], status="fail"),
    ):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 502
    assert response.headers["content-type"].startswith("application/problem+json")
    body = response.json()
    assert body["ok"] is False
    assert body["served_by"] is None
    assert {a["outcome"] for a in body["attempts"]} == {"http_error"}


async def test_deadline_expiry_returns_504(engine_stack):
    async with (
        control(engine_stack["direct"], engine_stack["primary"], delay_ms=2_000),
        control(engine_stack["direct"], engine_stack["backup"], delay_ms=2_000),
    ):
        started = time.perf_counter()
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")
        wall_ms = (time.perf_counter() - started) * 1000

    assert response.status_code == 504
    assert response.json()["ok"] is False
    assert wall_ms < 600
    assert float(response.headers["x-elapsed-ms"]) < 600


async def test_missing_artifact_on_both_sides_is_404(engine_stack):
    response = await engine_stack["http"].get("/v1/artifacts/no-such-thing")
    assert response.status_code == 404
    assert response.json()["detail"]


async def test_version_lookup_checks_version_and_digest(engine_stack):
    response = await engine_stack["http"].get("/v1/artifacts/billing-service/4.2.1")
    assert response.status_code == 200
    body = response.json()
    assert body["version"] == "4.2.1"
    assert body["digest"].startswith("sha256:")
    assert body["replica"] == "primary"


async def test_replicas_endpoint_and_control_proxy(engine_stack):
    body = (await engine_stack["http"].get("/v1/replicas")).json()
    assert {r["role"] for r in body["replicas"]} == {"primary", "backup"}
    assert all(r["reachable"] for r in body["replicas"])

    await engine_stack["http"].post(
        "/v1/replicas/backup/control", json={"delay_ms": 123}
    )
    state = (await engine_stack["http"].get("/v1/replicas/backup/control")).json()
    assert state["control"]["delay_ms"] == 123
    await engine_stack["http"].post("/v1/replicas/backup/control/reset")


async def test_docs_and_openapi_available(engine_stack):
    for path in ("/docs", "/openapi.json"):
        response = await engine_stack["http"].get(path)
        assert response.status_code == 200


# ---------------------------------------------------- concurrency / isolation


async def test_limiter_caps_upstream_inflight_at_four(engine_stack):
    async with control(engine_stack["direct"], engine_stack["primary"], delay_ms=300):
        responses = await asyncio.gather(
            *[engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}") for _ in range(8)]
        )

    # Under overload the gateway may time out, but it must never exceed the
    # upstream cap nor answer a query it did not complete.
    assert all(r.status_code in (200, 504) for r in responses)
    assert any(r.status_code == 200 for r in responses)
    for response in responses:
        if response.status_code == 200:
            assert response.headers["x-served-by"] in {"primary", "backup"}
        else:
            assert response.json()["ok"] is False

    snapshot = (await engine_stack["http"].get("/v1/limiter")).json()
    assert snapshot["active"] == 0
    assert snapshot["waiting"] == 0
    assert snapshot["max_active"] <= 4
    assert snapshot["total_admitted"] == snapshot["total_released"]


async def test_primary_requests_are_not_displaced_by_hedges(engine_stack):
    """A flood of hedges must not starve queries that are waiting as primary."""

    async with control(engine_stack["direct"], engine_stack["primary"], delay_ms=250):
        first_wave = [
            asyncio.create_task(engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}"))
            for _ in range(4)
        ]
        # While all four slots are busy, queue more queries.  Their primary
        # attempts (priority 0) must be served before the hedges (priority 10)
        # created by the first wave.
        await asyncio.sleep(0.03)
        second_wave = [
            asyncio.create_task(engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}"))
            for _ in range(2)
        ]
        responses = await asyncio.gather(*first_wave, *second_wave)

    # The second wave completes within the budget because primaries keep
    # priority; all answers are genuine successes.
    assert all(r.status_code == 200 for r in responses)
    assert all(r.headers["x-served-by"] in {"primary", "backup"} for r in responses)

    snapshot = (await engine_stack["http"].get("/v1/limiter")).json()
    assert snapshot["max_active"] <= 4
    assert snapshot["active"] == 0
    assert snapshot["total_admitted"] == snapshot["total_released"]


async def test_hedges_queue_behind_waiting_primaries(engine_stack):
    """Directly assert the limiter's priority ordering."""

    from gateway.limiter import PRIORITY_HEDGE, PRIORITY_PRIMARY, UpstreamLimiter

    limiter = UpstreamLimiter(1)
    holder = await limiter.acquire("primary", PRIORITY_PRIMARY)

    order: list[str] = []

    async def wait_for(name: str, priority: int) -> None:
        slot = await limiter.acquire(name, priority)
        order.append(name)
        limiter.release(slot)

    hedge = asyncio.create_task(wait_for("hedge", PRIORITY_HEDGE))
    await asyncio.sleep(0.01)
    primary = asyncio.create_task(wait_for("primary", PRIORITY_PRIMARY))
    await asyncio.sleep(0.01)

    limiter.release(holder)
    await asyncio.gather(hedge, primary)

    assert order == ["primary", "hedge"]


async def test_client_disconnect_reclaims_slot(stack):
    primary = stack["primary"]
    gateway_url = stack["http"].base_url
    async with control(httpx.AsyncClient(), primary, delay_ms=2_000):
        with pytest.raises(httpx.ReadTimeout):
            # Abandon the request after 80 ms; the gateway must cancel the
            # upstream call and free the slot.
            await httpx.AsyncClient().get(
                str(gateway_url) + f"/v1/artifacts/{ARTIFACT}", timeout=0.08
            )
        deadline = time.monotonic() + 3
        snapshot = {}
        while time.monotonic() < deadline:
            snapshot = (await stack["http"].get("/v1/limiter")).json()
            if snapshot["active"] == 0 and snapshot["waiting"] == 0:
                break
            await asyncio.sleep(0.05)
    assert snapshot["active"] == 0
    assert snapshot["waiting"] == 0
    assert snapshot["total_admitted"] == snapshot["total_released"]

    # The gateway is still fully usable afterwards.
    response = await stack["http"].get(f"/v1/artifacts/{ARTIFACT}")
    assert response.status_code == 200


# ------------------------------------------------------------- limiter details


async def test_release_is_idempotent_and_ticket_checked():
    """A late or duplicated release must not free somebody else's slot."""

    from gateway.limiter import PRIORITY_PRIMARY, UpstreamLimiter

    limiter = UpstreamLimiter(1)
    first = await limiter.acquire("primary", PRIORITY_PRIMARY)
    assert limiter.release(first) is True
    assert limiter.release(first) is False  # duplicate release ignored

    second = await limiter.acquire("primary", PRIORITY_PRIMARY)
    # A very late release of the old ticket must not evict the new owner.
    assert limiter.release(first) is False
    assert limiter.active_count == 1
    assert limiter.release(second) is True
    assert limiter.active_count == 0
    assert limiter.total_admitted == limiter.total_released


async def test_waiter_cancelled_while_queued_does_not_leak_a_slot():
    from gateway.limiter import PRIORITY_HEDGE, PRIORITY_PRIMARY, UpstreamLimiter

    limiter = UpstreamLimiter(1)
    holder = await limiter.acquire("primary", PRIORITY_PRIMARY)

    queued: list = []

    async def wait() -> None:
        slot = await limiter.acquire("backup", PRIORITY_HEDGE)
        queued.append(slot)
        limiter.release(slot)

    waiter = asyncio.create_task(wait())
    await asyncio.sleep(0.01)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    limiter.release(holder)
    assert limiter.active_count == 0
    assert limiter.waiting_count == 0
    assert queued == []

    # Still usable afterwards.
    slot = await limiter.acquire("primary", PRIORITY_PRIMARY)
    limiter.release(slot)
    assert limiter.active_count == 0


# --------------------------------------------------------- more engine cases


async def test_stalled_response_body_times_out_to_the_other_copy(engine_stack):
    # The primary starts a 200 but never finishes the body within the budget.
    async with control(
        engine_stack["direct"], engine_stack["primary"], stall_body_ms=1_500
    ):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 200
    assert response.headers["x-served-by"] == "backup"


async def test_both_stalled_returns_504_not_truncated_body(engine_stack):
    async with (
        control(engine_stack["direct"], engine_stack["primary"], stall_body_ms=1_500),
        control(engine_stack["direct"], engine_stack["backup"], stall_body_ms=1_500),
    ):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")

    assert response.status_code == 504
    body = response.json()
    assert body["ok"] is False
    assert len(body["attempts"]) == 2
    assert all(a["outcome"] != "ok" for a in body["attempts"])


async def test_version_missing_everywhere_is_404(engine_stack):
    response = await engine_stack["http"].get("/v1/artifacts/checkout-api/9.9.9")
    assert response.status_code == 404
    assert response.json()["status"] == 404


async def test_invalid_path_segment_is_rejected(engine_stack):
    response = await engine_stack["http"].get("/v1/artifacts/..%2F..%2Fetc")
    assert response.status_code in (404, 422)


async def test_control_plane_traffic_does_not_consume_query_slots(stack):
    async with (
        httpx.AsyncClient() as direct,
        control(direct, stack["primary"], delay_ms=2_000),
    ):
        slow_queries = [
            asyncio.create_task(stack["http"].get(f"/v1/artifacts/{ARTIFACT}"))
            for _ in range(4)
        ]
        await asyncio.sleep(0.05)
        # All four query slots are busy; admin calls must still answer.
        replicas = await stack["http"].get("/v1/replicas")
        assert replicas.status_code == 200
        limiter = (await stack["http"].get("/v1/limiter")).json()
        assert limiter["capacity"] == 4
        await asyncio.gather(*slow_queries, return_exceptions=True)


async def test_repeated_disconnects_do_not_leak_slots(stack):
    async with (
        httpx.AsyncClient() as direct,
        control(direct, stack["primary"], delay_ms=1_500),
    ):
        for _ in range(6):
            with pytest.raises(httpx.ReadTimeout):
                await httpx.AsyncClient().get(
                    str(stack["http"].base_url) + f"/v1/artifacts/{ARTIFACT}",
                    timeout=0.05,
                )
        await asyncio.sleep(0.3)

    snapshot = (await stack["http"].get("/v1/limiter")).json()
    assert snapshot["active"] == 0
    assert snapshot["waiting"] == 0
    assert snapshot["max_active"] <= 4
    assert snapshot["total_admitted"] == snapshot["total_released"]

    response = await stack["http"].get(f"/v1/artifacts/{ARTIFACT}")
    assert response.status_code == 200
    assert response.headers["x-served-by"] == "primary"


async def test_late_backup_reply_cannot_rewrite_a_primary_result(engine_stack):
    # Primary answers at ~100 ms, backup is slow.  The query returns the
    # primary result immediately; the cancelled backup attempt must not
    # disturb the gateway afterwards.
    async with control(engine_stack["direct"], engine_stack["backup"], delay_ms=300):
        response = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")
        assert response.status_code == 200
        assert response.headers["x-served-by"] == "primary"
        assert response.headers["x-hedged"] == "false"

        # Let any stray upstream reply arrive, then confirm nothing changed.
        await asyncio.sleep(0.4)
        follow_up = await engine_stack["http"].get(f"/v1/artifacts/{ARTIFACT}")
        assert follow_up.headers["x-served-by"] == "primary"
        assert follow_up.json()["served_by"] == "primary"

    snapshot = (await engine_stack["http"].get("/v1/limiter")).json()
    assert snapshot["active"] == 0
    assert snapshot["total_admitted"] == snapshot["total_released"]
