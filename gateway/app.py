"""Read-only artifact version gateway with hedged queries.

Public API
----------
``GET /docs``                  Swagger UI (interactive control + queries)
``GET /healthz``               Gateway liveness and limiter snapshot
``GET /v1/artifacts/{artifact}``               Version list, hedged
``GET /v1/artifacts/{artifact}/{version}``     One version, hedged
``GET /v1/replicas``           Live state of both directory copies
``GET /v1/replicas/{role}/control``            Read a replica's fault state
``POST /v1/replicas/{role}/control``           Change a replica's fault state
``POST /v1/replicas/{role}/control/reset``     Heal a replica
``GET /v1/limiter``            Upstream concurrency counters

Every hedged answer carries the ``X-Served-By`` header, the picked replica is
in the body's ``served_by`` field, and ``X-Hedged`` says whether the backup was
needed.

Errors are explicit - the gateway never fabricates a success:

* both replicas failed           -> ``502 application/problem+json``
* 600 ms budget expired          -> ``504 application/problem+json``
* unknown artifact in both copies-> ``404 application/problem+json``
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Path, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .config import Settings
from .engine import HedgeEngine, HedgeResult, quote_segment, valid_segment
from .limiter import UpstreamLimiter


class ControlState(BaseModel):
    delay_ms: int = Field(0, ge=0, le=30_000, description="Latency before answering.")
    status: str = Field("ok", pattern="^(ok|fail)$", description="`fail` -> 503.")
    fail_first: int = Field(0, ge=0, le=10_000, description="Next N calls return 503.")
    garble: bool = Field(False, description="200 OK with truncated JSON body.")
    stall_body_ms: int = Field(
        0, ge=0, le=30_000, description="Pause mid-body this long."
    )


def create_app(
    settings: Settings | None = None,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> FastAPI:
    """Build the gateway application.

    ``transport`` is only used by tests to simulate the replicas in-process;
    production always talks to real HTTP services.
    """

    config = settings or Settings.from_env()
    role_urls = {"primary": config.primary_url, "backup": config.backup_url}
    limiter = UpstreamLimiter(config.max_upstream_inflight)

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        client = httpx.AsyncClient(
            timeout=httpx.Timeout(config.total_budget_ms / 1000 * 2),
            limits=httpx.Limits(
                max_connections=config.max_upstream_inflight,
                max_keepalive_connections=config.max_upstream_inflight,
            ),
            follow_redirects=False,
            transport=transport,
        )
        # Control-plane calls (`/v1/replicas/...`) get their own pool: they are
        # not artifact queries and must not consume one of the query slots,
        # nor block behind slow artifact traffic.
        admin = httpx.AsyncClient(
            timeout=httpx.Timeout(2.0),
            limits=httpx.Limits(max_connections=8, max_keepalive_connections=8),
            follow_redirects=False,
            transport=transport,
        )
        application.state.client = client
        application.state.admin_client = admin
        application.state.limiter = limiter
        application.state.settings = config
        application.state.engine = HedgeEngine(config, limiter, client)
        try:
            yield
        finally:
            limiter.close_waiters()
            await client.aclose()
            await admin.aclose()

    app = FastAPI(
        title="Artifact Directory Gateway",
        version="1.0.0",
        lifespan=lifespan,
        description=(
            "Read-only, hedged queries over two local artifact directory copies.\n\n"
            "**Query policy**\n\n"
            "1. Ask the **primary** copy first.\n"
            f"2. If no *complete, valid* success arrives within "
            f"**{config.hedge_delay_ms} ms**, also ask the **backup** copy.\n"
            "3. If the primary fails early (5xx, transport error, corrupt body), "
            "ask the backup immediately.\n"
            "4. The first complete success wins and its replica/version is "
            "reported in `served_by` / `version`.\n"
            "5. A failure on one side never ends the query while the other side "
            "is still running.\n"
            f"6. The whole query is capped at **{config.total_budget_ms} ms**.\n"
            "   If both copies fail or the cap expires, the gateway returns an "
            "error - never a partial or made-up success.\n\n"
            "**Concurrency**\n\n"
            f"At most **{config.max_upstream_inflight}** upstream requests may be "
            "in flight at once. Backup (hedge) requests wait behind primary "
            "requests, so a retry can never evict a query that is already "
            "waiting. Slots are released exactly once, even when the client "
            "disconnects or the deadline fires; late replies are discarded.\n\n"
            "**Try it**\n\n"
            "1. `GET /v1/replicas` to see both copies.\n"
            "2. `POST /v1/replicas/primary/control` with "
            '`{"delay_ms": 400}` and query `/v1/artifacts/checkout-api` - the '
            "answer will come from `backup` after the hedge fires.\n"
            "3. `POST /v1/replicas/backup/control` with "
            '`{"status": "fail"}` to see the primary still win.\n'
            "4. `POST .../control/reset` to heal a copy."
        ),
        openapi_tags=[
            {"name": "queries", "description": "Hedged, read-only artifact queries."},
            {"name": "replicas", "description": "Inspect and steer the two copies."},
            {"name": "ops", "description": "Liveness and concurrency telemetry."},
        ],
    )
    app.state.limiter = limiter
    app.state.settings = config

    def _engine(request: Request) -> HedgeEngine:
        return request.app.state.engine

    def _problem(
        status: int,
        kind: str,
        detail: str,
        result: HedgeResult | None = None,
    ) -> JSONResponse:
        body: dict[str, Any] = {
            "type": f"about:blank#{kind}",
            "title": kind.replace("_", " "),
            "status": status,
            "detail": detail,
            "served_by": None,
            "version": None,
            "ok": False,
        }
        if result is not None:
            body.update(result.public())
            body["status"] = status
        headers = {
            "X-Hedged": "false" if result is None else str(result.hedged).lower()
        }
        if result is not None:
            headers["X-Elapsed-Ms"] = f"{result.elapsed_ms:.1f}"
            if result.hedge_launched_ms is not None:
                headers["X-Hedge-Launched-Ms"] = f"{result.hedge_launched_ms:.1f}"
        return JSONResponse(
            body,
            status_code=status,
            media_type="application/problem+json",
            headers=headers,
        )

    @app.get("/healthz", tags=["ops"], summary="Gateway liveness")
    async def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "hedge_delay_ms": config.hedge_delay_ms,
            "total_budget_ms": config.total_budget_ms,
            "max_upstream_inflight": config.max_upstream_inflight,
            "primary_url": config.primary_url,
            "backup_url": config.backup_url,
            "limiter": limiter.snapshot(),
        }

    @app.get("/v1/limiter", tags=["ops"], summary="Upstream concurrency counters")
    async def limiter_state() -> dict[str, Any]:
        return limiter.snapshot()

    async def _watch_disconnect(
        request: Request, engine_task: asyncio.Task, state: dict[str, bool]
    ) -> None:
        """Cancel the in-flight query as soon as the caller goes away."""

        try:
            while not engine_task.done():
                try:
                    disconnected = await request.is_disconnected()
                except Exception:  # pragma: no cover - transport edge cases
                    # A broken receive channel cannot tell us anything more
                    # useful; the query still finishes on its own deadline.
                    disconnected = False
                if disconnected:
                    state["client_gone"] = True
                    engine_task.cancel()
                    return
                await asyncio.sleep(0.02)
        except asyncio.CancelledError:
            return

    async def _query(
        request: Request, path: str, artifact: str, version: str | None
    ) -> Response:
        engine = _engine(request)
        state = {"client_gone": False}
        engine_task: asyncio.Task[HedgeResult] = asyncio.create_task(
            engine.execute(path, expected_artifact=artifact, expected_version=version)
        )
        watcher = asyncio.create_task(_watch_disconnect(request, engine_task, state))

        try:
            result = await engine_task
        except asyncio.CancelledError:
            # The engine's ``finally`` has already cancelled the upstream
            # attempts and given their slots back.  If *we* are not being
            # cancelled, the cancellation came from the disconnect watcher:
            # there is nobody left to answer, but returning quietly keeps the
            # server log clean.  A genuine shutdown cancellation is re-raised.
            current = asyncio.current_task()
            shutting_down = current is not None and current.cancelling() > 0
            if not state["client_gone"] or shutting_down:
                raise
            return Response(status_code=499)
        finally:
            watcher.cancel()
            await asyncio.gather(watcher, return_exceptions=True)

        headers = {
            "X-Hedged": str(result.hedged).lower(),
            "X-Elapsed-Ms": f"{result.elapsed_ms:.1f}",
        }
        if result.hedge_launched_ms is not None:
            headers["X-Hedge-Launched-Ms"] = f"{result.hedge_launched_ms:.1f}"

        if result.ok:
            assert result.payload is not None
            headers["X-Served-By"] = result.served_by or ""
            headers["X-Replica-Version"] = result.version or ""
            # Echo the routing decision in the body as well: `/docs` renders
            # bodies, so this is how the adopted replica and version are seen
            # without inspecting headers.
            body = dict(result.payload)
            body["served_by"] = result.served_by
            body["hedged"] = result.hedged
            body["elapsed_ms"] = round(result.elapsed_ms, 1)
            if "versions" in body:
                body["version"] = result.version
            return JSONResponse(body, headers=headers)

        statuses = {a.status_code for a in result.attempts}
        if statuses == {404}:
            # Both copies agree the artifact/version does not exist.
            return _problem(
                404,
                "not_found",
                "no replica knows this artifact/version",
                result,
            )

        if result.reason == "deadline":
            return _problem(
                504,
                "upstream_timeout",
                (
                    f"no complete answer within {config.total_budget_ms} ms; "
                    "returning an error rather than a partial result"
                ),
                result,
            )

        if 404 in statuses:
            # One copy lacks the artifact while the other never answered
            # usefully: the truth is unknown, so do not pretend it is a 404.
            return _problem(
                502,
                "incomplete_lookup",
                "one replica lacks this artifact while the other failed; "
                "the gateway does not guess",
                result,
            )

        return _problem(
            502,
            "upstream_failure",
            "both directory replicas failed to produce a complete answer",
            result,
        )

    @app.get(
        "/v1/artifacts/{artifact}",
        tags=["queries"],
        summary="List an artifact's versions (hedged)",
        response_description="Newest version first; see X-Served-By for the replica.",
    )
    async def query_artifact(
        request: Request,
        artifact: str = Path(..., min_length=1, max_length=128),
    ) -> Response:
        if not valid_segment(artifact):
            raise HTTPException(status_code=422, detail="invalid artifact name")
        return await _query(
            request,
            f"/v1/artifacts/{quote_segment(artifact)}",
            artifact,
            None,
        )

    @app.get(
        "/v1/artifacts/{artifact}/{version}",
        tags=["queries"],
        summary="Read one artifact version (hedged)",
    )
    async def query_version(
        request: Request,
        artifact: str = Path(..., min_length=1, max_length=128),
        version: str = Path(..., min_length=1, max_length=128),
    ) -> Response:
        if not valid_segment(artifact) or not valid_segment(version):
            raise HTTPException(status_code=422, detail="invalid artifact or version")
        return await _query(
            request,
            f"/v1/artifacts/{quote_segment(artifact)}/{quote_segment(version)}",
            artifact,
            version,
        )

    # -------------------------------------------------------------- replicas

    async def _replica_call(
        request: Request, role: str, method: str, suffix: str, json_body: Any = None
    ) -> Any:
        if role not in role_urls:
            raise HTTPException(status_code=404, detail="unknown replica role")
        client: httpx.AsyncClient = request.app.state.admin_client
        url = role_urls[role] + suffix
        try:
            response = await client.request(method, url, json=json_body, timeout=2.0)
        except httpx.HTTPError as exc:
            raise HTTPException(
                status_code=502, detail=f"{role} unreachable: {type(exc).__name__}"
            ) from exc
        if response.status_code >= 400:
            raise HTTPException(
                status_code=response.status_code,
                detail=response.text[:300] or f"{role} returned {response.status_code}",
            )
        return response.json()

    @app.get(
        "/v1/replicas", tags=["replicas"], summary="State of both directory copies"
    )
    async def replicas(request: Request) -> dict[str, Any]:
        async def one(role: str) -> dict[str, Any]:
            try:
                health = await _replica_call(request, role, "GET", "/healthz")
                control = await _replica_call(request, role, "GET", "/control")
                return {"role": role, "reachable": True, **control, "health": health}
            except HTTPException as exc:
                return {"role": role, "reachable": False, "detail": exc.detail}

        return {"replicas": await asyncio.gather(one("primary"), one("backup"))}

    @app.get(
        "/v1/replicas/{role}/control",
        tags=["replicas"],
        summary="Read a replica's fault-injection state",
    )
    async def get_replica_control(role: str, request: Request) -> Any:
        return await _replica_call(request, role, "GET", "/control")

    @app.post(
        "/v1/replicas/{role}/control",
        tags=["replicas"],
        summary="Set a replica's delay / failure mode",
    )
    async def set_replica_control(
        role: str, update: ControlState, request: Request
    ) -> Any:
        return await _replica_call(
            request, role, "POST", "/control", json_body=update.model_dump()
        )

    @app.post(
        "/v1/replicas/{role}/control/reset",
        tags=["replicas"],
        summary="Heal a replica (no delay, no failures)",
    )
    async def reset_replica_control(role: str, request: Request) -> Any:
        return await _replica_call(request, role, "POST", "/control/reset")

    return app


app = create_app()
