"""FastAPI REST and WebSocket server exposing the Factorio single-writer broker."""

from __future__ import annotations

import contextlib
import os
import pathlib
from collections.abc import AsyncIterator
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from factorio_bridge.broker import BrokerError, FactorioBroker, RunLogger
from factorio_bridge.dag import DagSnapshot
from factorio_bridge.event_store import SqliteEventStore
from factorio_bridge.models import (
    AgentSummary,
    BatchRequest,
    BatchResponse,
    CheckpointRequest,
    DirectiveAckRequest,
    DirectiveRecord,
    DirectiveRequest,
    DrillKind,
    DrillRequest,
    ErrorDetail,
    GoalUpdateRequest,
    HealthStatus,
    LlmCallRecord,
    LlmSummary,
    MacroStatus,
    OverlayRequest,
    ReservationRecord,
    ReservationRenewRequest,
    ReservationRequest,
    ReservationResponse,
    ResetAndRunMacroRequest,
    RunEventsPage,
    RunIndex,
    RunMetadataRecord,
    RunMetadataRequest,
    RunSummary,
    SpawnAgentRequest,
    SwarmCommandAckRequest,
    SwarmCommandRecord,
    SwarmCommandRequest,
    SwarmControlState,
    SwarmControlUpdateRequest,
    SwarmLaunchRequest,
    SwarmRunnerStatus,
    SwarmStopRequest,
    TelemetrySnapshot,
    WorldResetRequest,
    WorldResetResponse,
)
from factorio_bridge.rcon_client import PriorityRconClient, load_rcon_config, parse_env_file

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]


def _resolve_cors_origins(env_path: pathlib.Path | None = None) -> list[str]:
    file_values = parse_env_file(env_path if env_path is not None else REPO_ROOT / ".env")
    raw = os.environ.get("DASHBOARD_ORIGIN") or file_values.get("DASHBOARD_ORIGIN") or "http://localhost:5173"
    origins = [item.strip() for item in raw.split(",") if item.strip()]
    if "http://localhost:5173" in origins and "http://127.0.0.1:5173" not in origins:
        origins.append("http://127.0.0.1:5173")
    return origins


def _build_default_broker() -> FactorioBroker:
    env_path = REPO_ROOT / ".env"
    rcon_config = load_rcon_config(env_path)
    runs_dir = pathlib.Path(os.environ.get("FACTORIO_RUNS_DIR") or (REPO_ROOT / "runs"))
    rcon_client = PriorityRconClient(rcon_config)
    run_logger = RunLogger(runs_dir)
    broker = FactorioBroker(rcon_client, run_logger)
    sqlite_path = os.environ.get("FACTORIO_SQLITE_PATH", "").strip()
    if sqlite_path:
        store = SqliteEventStore(
            pathlib.Path(sqlite_path),
            run_id_provider=lambda: run_logger.run_id,
        )
        broker.add_event_sink(store)
        broker._owned_closers.append(store.close)
    return broker


def create_app(
    broker: FactorioBroker | None = None,
    *,
    start_poller: bool = True,
    cors_origins: list[str] | None = None,
) -> FastAPI:
    active_broker = broker if broker is not None else _build_default_broker()

    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        await active_broker.start(start_poller=start_poller)
        try:
            yield
        finally:
            await active_broker.stop()

    app = FastAPI(
        title="Factorio Agent Bridge",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.broker = active_broker

    origins = cors_origins if cors_origins is not None else _resolve_cors_origins()
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(BrokerError)
    async def _broker_error_handler(_request: Any, exc: BrokerError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"ok": False, "error": exc.error.model_dump()},
        )

    @app.get("/api/health", response_model=HealthStatus)
    async def get_health() -> HealthStatus:
        return active_broker.get_health()

    @app.get("/api/telemetry", response_model=TelemetrySnapshot)
    async def get_telemetry(fresh: bool = Query(default=False)) -> TelemetrySnapshot:
        return await active_broker.get_telemetry(fresh=fresh)

    @app.get("/api/dag", response_model=DagSnapshot | None)
    async def get_dag() -> dict[str, Any] | None:
        return active_broker.get_dag_snapshot()

    @app.post("/api/dag", response_model=DagSnapshot)
    async def post_dag(req: DagSnapshot) -> dict[str, Any]:
        return await active_broker.publish_dag_snapshot(req)

    @app.post("/api/dag/goal")
    async def post_dag_goal(req: GoalUpdateRequest) -> dict[str, Any]:
        return await active_broker.update_goal(req)

    @app.get("/api/swarm/control", response_model=SwarmControlState)
    async def get_swarm_control() -> SwarmControlState:
        return active_broker.get_swarm_control()

    @app.post("/api/swarm/control", response_model=SwarmControlState)
    async def post_swarm_control(req: SwarmControlUpdateRequest) -> SwarmControlState:
        return await active_broker.update_swarm_control(req)

    @app.get("/api/swarm/commands", response_model=list[SwarmCommandRecord])
    async def get_swarm_commands(status: str | None = Query(default=None)) -> list[SwarmCommandRecord]:
        return active_broker.list_swarm_commands(status=status)

    @app.post("/api/swarm/commands", response_model=SwarmCommandRecord, status_code=201)
    async def post_swarm_command(req: SwarmCommandRequest) -> SwarmCommandRecord:
        return await active_broker.enqueue_swarm_command(req)

    @app.post("/api/swarm/commands/{command_id}/ack", response_model=SwarmCommandRecord)
    async def post_swarm_command_ack(
        command_id: str,
        req: SwarmCommandAckRequest | None = None,
    ) -> SwarmCommandRecord:
        body = req if req is not None else SwarmCommandAckRequest()
        return await active_broker.ack_swarm_command(
            command_id,
            status=body.status,
            note=body.note,
        )

    @app.post("/api/telemetry/llm", response_model=LlmCallRecord, status_code=201)
    async def post_telemetry_llm(req: LlmCallRecord) -> LlmCallRecord:
        return await active_broker.record_llm_call(req)

    @app.get("/api/telemetry/llm/summary", response_model=LlmSummary)
    async def get_telemetry_llm_summary(recent_limit: int = Query(default=20, ge=1, le=100)) -> LlmSummary:
        return active_broker.get_llm_summary(recent_limit=recent_limit)

    @app.post("/api/checkpoints")
    async def post_checkpoint(req: CheckpointRequest) -> dict[str, Any]:
        return await active_broker.save_checkpoint(req)

    @app.post("/api/drills/{kind}")
    async def post_drill(
        kind: DrillKind,
        req: DrillRequest | None = None,
    ) -> dict[str, Any]:
        return await active_broker.trigger_drill(kind, req)

    @app.post("/api/reset")
    async def post_reset() -> dict[str, Any]:
        return await active_broker.reset()

    @app.post("/api/world/reset", response_model=WorldResetResponse)
    async def post_world_reset(req: WorldResetRequest | None = None) -> WorldResetResponse:
        body = req if req is not None else WorldResetRequest()
        return await active_broker.reset_factorio_world(body)

    @app.post("/api/swarm/launch", response_model=SwarmRunnerStatus)
    async def post_swarm_launch(req: SwarmLaunchRequest | None = None) -> SwarmRunnerStatus:
        body = req if req is not None else SwarmLaunchRequest()
        return await active_broker.launch_swarm(body)

    @app.post("/api/swarm/stop", response_model=SwarmRunnerStatus)
    async def post_swarm_stop(req: SwarmStopRequest | None = None) -> SwarmRunnerStatus:
        body = req if req is not None else SwarmStopRequest()
        return await active_broker.stop_swarm(body)

    @app.get("/api/swarm/runner", response_model=SwarmRunnerStatus)
    async def get_swarm_runner() -> SwarmRunnerStatus:
        return active_broker.get_swarm_runner()

    @app.post("/api/macros/reset-and-run", response_model=MacroStatus, status_code=202)
    async def post_macro_reset_and_run(
        req: ResetAndRunMacroRequest | None = None,
    ) -> MacroStatus:
        body = req if req is not None else ResetAndRunMacroRequest()
        return await active_broker.start_reset_and_run_macro(body)

    @app.get("/api/macros/{macro_id}", response_model=MacroStatus)
    async def get_macro_status(macro_id: str) -> MacroStatus:
        return active_broker.get_macro_status(macro_id)

    @app.get("/api/agents", response_model=list[AgentSummary])
    async def get_agents() -> list[AgentSummary]:
        return await active_broker.list_agents()

    @app.post("/api/agents", response_model=AgentSummary, status_code=201)
    async def post_agent(req: SpawnAgentRequest) -> AgentSummary:
        return await active_broker.spawn_agent(
            req.agent_id,
            parent_agent_id=req.parent_agent_id,
            role=req.role,
            color=req.color,
            starter_kit=req.starter_kit,
            position=req.position,
            force=req.force,
            reflex_retreat_on_damage=req.reflex_retreat_on_damage,
        )

    @app.post("/api/batch", response_model=BatchResponse)
    async def post_batch(req: BatchRequest) -> BatchResponse:
        return await active_broker.execute_batch(req)

    @app.delete("/api/agents/{agent_id}")
    async def delete_agent(agent_id: str) -> dict[str, Any]:
        return await active_broker.despawn_agent(agent_id)

    @app.get("/api/agents/{agent_id}/state")
    async def get_agent_state(agent_id: str) -> dict[str, Any]:
        return await active_broker.get_agent_state(agent_id)

    @app.post("/api/agents/{agent_id}/actions/{action}")
    async def post_agent_action(
        agent_id: str,
        action: str,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await active_broker.dispatch_action(agent_id, action, body or {})

    @app.post("/api/agents/{agent_id}/pause")
    async def post_agent_pause(agent_id: str) -> dict[str, Any]:
        return await active_broker.pause_agent(agent_id)

    @app.post("/api/agents/{agent_id}/resume")
    async def post_agent_resume(agent_id: str) -> dict[str, Any]:
        return await active_broker.resume_agent(agent_id)

    @app.post("/api/agents/{agent_id}/cancel")
    async def post_agent_cancel(agent_id: str) -> dict[str, Any]:
        return await active_broker.dispatch_action(agent_id, "cancel_task", {})

    @app.post("/api/agents/{agent_id}/directive", response_model=DirectiveRecord, status_code=201)
    async def post_agent_directive(agent_id: str, req: DirectiveRequest) -> DirectiveRecord:
        return await active_broker.add_directive(agent_id, req.text, pause=req.pause)

    @app.post(
        "/api/agents/{agent_id}/directives/{directive_id}/ack",
        response_model=DirectiveRecord,
    )
    async def post_agent_directive_ack(
        agent_id: str,
        directive_id: str,
        req: DirectiveAckRequest,
    ) -> DirectiveRecord:
        return await active_broker.ack_directive(
            agent_id,
            directive_id,
            status=req.status,
            note=req.note,
        )

    @app.post("/api/overlay")
    async def post_overlay(req: OverlayRequest) -> dict[str, Any]:
        return await active_broker.set_overlay_enabled(req.enabled)

    @app.get("/api/reservations", response_model=list[ReservationRecord])
    async def get_reservations(agent_id: str | None = Query(default=None)) -> list[ReservationRecord]:
        return await active_broker.list_reservations(agent_id=agent_id)

    @app.post("/api/reservations", response_model=ReservationResponse, status_code=201)
    async def post_reservation(req: ReservationRequest) -> ReservationResponse:
        return await active_broker.create_reservation(req)

    @app.post("/api/reservations/{reservation_id}/renew", response_model=ReservationRecord)
    async def post_reservation_renew(
        reservation_id: str,
        req: ReservationRenewRequest | None = None,
    ) -> ReservationRecord:
        ttl_s = req.ttl_s if req is not None else None
        return await active_broker.renew_reservation(reservation_id, ttl_s=ttl_s)

    @app.delete("/api/reservations/{reservation_id}")
    async def delete_reservation(reservation_id: str) -> dict[str, Any]:
        return await active_broker.release_reservation(reservation_id)

    @app.get("/api/runs", response_model=list[RunSummary])
    async def get_runs() -> list[RunSummary]:
        return active_broker.run_logger.list_runs()

    @app.get("/api/runs/{run_id:path}/metadata", response_model=RunMetadataRecord)
    async def get_run_metadata(run_id: str) -> RunMetadataRecord:
        try:
            return await active_broker.get_run_metadata_async(run_id)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail=ErrorDetail(
                    code="INVALID_RUN_ID",
                    message=str(exc),
                    hint="Use a run_id matching ^[A-Za-z0-9_-]{1,64}$.",
                ).model_dump(),
            ) from exc

    @app.post("/api/runs/{run_id:path}/metadata", response_model=RunMetadataRecord)
    async def post_run_metadata(run_id: str, req: RunMetadataRequest) -> RunMetadataRecord:
        try:
            return await active_broker.upsert_run_metadata(run_id, req)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail=ErrorDetail(
                    code="INVALID_RUN_ID",
                    message=str(exc),
                    hint="Use a run_id matching ^[A-Za-z0-9_-]{1,64}$.",
                ).model_dump(),
            ) from exc

    @app.get("/api/runs/{run_id:path}/index", response_model=RunIndex)
    async def get_run_index(run_id: str) -> RunIndex:
        try:
            return active_broker.run_logger.get_run_index(run_id)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail=ErrorDetail(
                    code="INVALID_RUN_ID",
                    message=str(exc),
                    hint="Use a run_id matching ^[A-Za-z0-9_-]{1,64}$.",
                ).model_dump(),
            ) from exc
        except FileNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail=ErrorDetail(
                    code="RUN_NOT_FOUND",
                    message=str(exc),
                    hint="List available runs via GET /api/runs.",
                ).model_dump(),
            ) from exc

    @app.get("/api/runs/{run_id:path}/events", response_model=RunEventsPage)
    async def get_run_events(
        run_id: str,
        after_seq: int = Query(default=0, ge=0),
        limit: int = Query(default=500, ge=1, le=5000),
        stride: int = Query(default=1, ge=1),
    ) -> RunEventsPage:
        try:
            return active_broker.run_logger.get_run_events(
                run_id,
                after_seq=after_seq,
                limit=limit,
                stride=stride,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail=ErrorDetail(
                    code="INVALID_RUN_ID",
                    message=str(exc),
                    hint="Use a run_id matching ^[A-Za-z0-9_-]{1,64}$.",
                ).model_dump(),
            ) from exc
        except FileNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail=ErrorDetail(
                    code="RUN_NOT_FOUND",
                    message=str(exc),
                    hint="List available runs via GET /api/runs.",
                ).model_dump(),
            ) from exc

    @app.websocket("/ws/events")
    async def ws_events(websocket: WebSocket) -> None:
        client = await active_broker.ws_manager.connect(websocket)
        try:
            while True:
                await websocket.receive_text()
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            await active_broker.ws_manager.disconnect(client)

    return app


def main() -> None:
    file_values = parse_env_file(REPO_ROOT / ".env")
    raw_port = os.environ.get("BRIDGE_PORT") or file_values.get("BRIDGE_PORT") or "8000"
    port = int(raw_port)
    uvicorn.run(create_app(), host="127.0.0.1", port=port)


if __name__ == "__main__":
    main()
