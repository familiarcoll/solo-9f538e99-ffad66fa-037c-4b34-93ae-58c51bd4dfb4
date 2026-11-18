"""A local directory replica used for testing the query gateway.

Layout of the directory tree::

    <DATA_ROOT>/<artifact>/<version>.json

Endpoints
---------
``GET /healthz``
    Liveness and basic state.
``GET /v1/artifacts/{artifact}``
    All known versions of one artifact, newest first.
``GET /v1/artifacts/{artifact}/{version}``
    One version record.
``GET /control``
    Current fault-injection state plus request counters.
``POST /control``
    Replace the fault-injection state (this is what the gateway's
    ``/v1/replicas/...`` admin routes proxy to).
``POST /control/reset``
    Back to a healthy, zero-delay replica.

Fault knobs (kept in memory, so a container restart resets them):

``delay_ms``
    Latency added before any answer is produced.
``status``
    ``ok`` or ``fail``; ``fail`` makes every artifact request return 503.
``fail_first``
    The next N artifact requests return 503, after which the replica heals.
``garble``
    Answer 200 but with a truncated JSON body (models a corrupt copy).
``stall_body_ms``
    Send half of the response body, wait, then send the rest.  Combined with
    the gateway's 600 ms budget this models a replica that "hangs" mid-answer.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field


class ControlState(BaseModel):
    delay_ms: int = Field(0, ge=0, le=30_000, description="Latency before answering.")
    status: Literal["ok", "fail"] = Field(
        "ok", description="`fail` answers every artifact request with 503."
    )
    fail_first: int = Field(
        0, ge=0, le=10_000, description="Next N artifact requests return 503."
    )
    garble: bool = Field(False, description="Answer 200 with truncated JSON.")
    stall_body_ms: int = Field(
        0,
        ge=0,
        le=30_000,
        description="Emit half the body, wait this long, then emit the rest.",
    )


@dataclass
class ReplicaState:
    name: str
    data_root: Path
    control: ControlState = field(default_factory=ControlState)
    started_at: float = field(default_factory=time.time)
    requests: int = 0
    ok: int = 0
    failed: int = 0
    in_flight: int = 0
    in_flight_peak: int = 0

    def counters(self) -> dict[str, int]:
        return {
            "requests": self.requests,
            "ok": self.ok,
            "failed": self.failed,
            "in_flight": self.in_flight,
            "in_flight_peak": self.in_flight_peak,
        }

    def enter(self) -> None:
        self.requests += 1
        self.in_flight += 1
        self.in_flight_peak = max(self.in_flight_peak, self.in_flight)

    def leave(self, ok: bool) -> None:
        self.in_flight -= 1
        if ok:
            self.ok += 1
        else:
            self.failed += 1


class _ClientGone(Exception):
    pass


def create_app(name: str | None = None, data_root: str | Path | None = None) -> FastAPI:
    state = ReplicaState(
        name=name or os.environ.get("REPLICA_NAME", "replica"),
        data_root=Path(data_root or os.environ.get("DATA_ROOT", "/data")),
    )
    lock = asyncio.Lock()

    app = FastAPI(
        title=f"Directory replica: {state.name}",
        description=(
            f"Read-only artifact directory copy for replica **{state.name}**.\n\n"
            f"Data root: `{state.data_root}`\n\n"
            "Use `POST /control` to inject latency or failures, then query the "
            "gateway to watch it hedge. Call `POST /control/reset` to heal."
        ),
        version="1.0.0",
        openapi_tags=[
            {"name": "directory", "description": "Read-only artifact lookups."},
            {"name": "control", "description": "Fault injection for testing."},
        ],
    )
    app.state.replica = state

    def ctl() -> ControlState:
        return state.control

    @app.get("/healthz", tags=["control"], summary="Liveness probe")
    async def healthz() -> dict[str, Any]:
        return {
            "replica": state.name,
            "healthy": ctl().status == "ok",
            "data_root": str(state.data_root),
            "uptime_s": round(time.time() - state.started_at, 3),
        }

    @app.get("/control", tags=["control"], summary="Read fault state and counters")
    async def get_control() -> dict[str, Any]:
        return {
            "replica": state.name,
            "control": ctl().model_dump(),
            "counters": state.counters(),
            "fail_first_remaining": ctl().fail_first,
            "uptime_s": round(time.time() - state.started_at, 3),
        }

    @app.post("/control", tags=["control"], summary="Replace the fault state")
    async def set_control(update: ControlState) -> dict[str, Any]:
        async with lock:
            state.control = update
        return {"replica": state.name, "control": state.control.model_dump()}

    @app.post("/control/reset", tags=["control"], summary="Heal the replica")
    async def reset_control() -> dict[str, Any]:
        async with lock:
            state.control = ControlState()
            state.requests = state.ok = state.failed = 0
            state.in_flight_peak = state.in_flight
        return {"replica": state.name, "control": state.control.model_dump()}

    async def sleep_unless_gone(seconds: float, request: Request) -> None:
        loop = asyncio.get_running_loop()
        end = loop.time() + seconds
        while True:
            remaining = end - loop.time()
            if remaining <= 0:
                return
            if await request.is_disconnected():
                raise _ClientGone
            await asyncio.sleep(min(remaining, 0.02))

    async def gate(request: Request) -> None:
        control = ctl()
        if control.status == "fail":
            raise HTTPException(status_code=503, detail="replica marked unhealthy")
        if control.fail_first > 0:
            control.fail_first -= 1
            raise HTTPException(status_code=503, detail="injected failure")
        if control.delay_ms:
            await sleep_unless_gone(control.delay_ms / 1000, request)

    def read_index(artifact: str) -> list[dict[str, Any]]:
        directory = state.data_root / artifact
        if not directory.is_dir():
            raise FileNotFoundError(artifact)
        versions: list[dict[str, Any]] = []
        for path in sorted(directory.glob("*.json")):
            try:
                versions.append(json.loads(path.read_text(encoding="utf-8")))
            except (OSError, ValueError):
                continue
        versions.sort(key=lambda item: str(item.get("published_at", "")), reverse=True)
        return versions

    def render(payload: dict[str, Any]) -> Response:
        control = ctl()
        body = json.dumps(payload, separators=(",", ":"))

        if control.garble:
            # A corrupt copy: 200 OK, but the body stops half way through.
            return Response(
                content=body[: max(1, len(body) // 2)],
                media_type="application/json",
                status_code=200,
                headers={"X-Replica-Corrupt": "1"},
            )

        if control.stall_body_ms:

            async def trickle():
                cut = max(1, len(body) // 2)
                yield body[:cut].encode()
                await asyncio.sleep(control.stall_body_ms / 1000)
                yield body[cut:].encode()

            return StreamingResponse(trickle(), media_type="application/json")

        return JSONResponse(payload)

    async def serve(request: Request, build) -> Response:
        state.enter()
        ok = False
        try:
            await gate(request)
            payload = build()
            ok = True
            return render(payload)
        except HTTPException:
            raise
        except _ClientGone as exc:
            raise HTTPException(status_code=499, detail="client disconnected") from exc
        except FileNotFoundError as exc:
            raise HTTPException(
                status_code=404, detail="not found in this copy"
            ) from exc
        finally:
            state.leave(ok)

    @app.get(
        "/v1/artifacts/{artifact}",
        tags=["directory"],
        summary="List artifact versions",
    )
    async def list_versions(artifact: str, request: Request) -> Response:
        def build() -> dict[str, Any]:
            return {
                "artifact": artifact,
                "replica": state.name,
                "versions": read_index(artifact),
            }

        return await serve(request, build)

    @app.get(
        "/v1/artifacts/{artifact}/{version}",
        tags=["directory"],
        summary="Read one artifact version",
    )
    async def get_version(artifact: str, version: str, request: Request) -> Response:
        def build() -> dict[str, Any]:
            path = state.data_root / artifact / f"{version}.json"
            if not path.is_file():
                raise FileNotFoundError(path)
            payload = json.loads(path.read_text(encoding="utf-8"))
            payload["replica"] = state.name
            return payload

        return await serve(request, build)

    return app


app = create_app()
