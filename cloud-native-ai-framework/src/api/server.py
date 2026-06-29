"""
API Server — FastAPI application exposing the framework over HTTP and WebSocket.

Endpoints:
  GET  /health                         Liveness probe
  GET  /agents                         List registered agents
  GET  /pipelines                      List pipelines
  POST /pipelines                      Register a new pipeline (JSON body)
  GET  /pipelines/{id}                 Get a pipeline
  POST /pipelines/{id}/trigger         Trigger a pipeline run
  GET  /pipelines/{id}/runs            List runs for a pipeline
  GET  /runs/{run_id}                  Get run details
  POST /webhooks/{pipeline_id}         Webhook trigger (validates secret)
  WS   /ws/runs/{run_id}               Stream run status updates
"""

from __future__ import annotations

from typing import Any

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from src.agents.registry import AgentRegistry
from src.pipelines.orchestrator import PipelineOrchestrator
from src.pipelines.pipeline import Pipeline
from src.utils.config import ApiConfig
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


# ── Request / Response schemas ─────────────────────────────────────────────────

class TriggerRequest(BaseModel):
    inputs: dict[str, Any] = {}


class PipelineCreateRequest(BaseModel):
    definition: dict[str, Any]   # raw pipeline YAML/JSON as a dict


# ── App factory ────────────────────────────────────────────────────────────────

def create_app(
    orchestrator: PipelineOrchestrator,
    registry: AgentRegistry,
    config: ApiConfig,
) -> FastAPI:
    app = FastAPI(
        title="Cloud-Native AI Automation Framework",
        description="REST API for managing AI agents and automation pipelines.",
        version="1.0.0",
    )

    app.add_middleware(
        CORSMiddleware,
        allow_origins=config.cors_origins,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    # ── Health ─────────────────────────────────────────────────────────────────

    @app.get("/health", tags=["system"])
    async def health():
        return {"status": "ok", "agents": registry.count(), "pipelines": orchestrator.pipeline_count()}

    # ── Agents ─────────────────────────────────────────────────────────────────

    @app.get("/agents", tags=["agents"])
    async def list_agents():
        return {"agents": registry.all_info()}

    # ── Pipelines ──────────────────────────────────────────────────────────────

    @app.get("/pipelines", tags=["pipelines"])
    async def list_pipelines():
        return {"pipelines": orchestrator.list_pipelines()}

    @app.post("/pipelines", tags=["pipelines"], status_code=201)
    async def create_pipeline(body: PipelineCreateRequest):
        try:
            pipeline = Pipeline.from_dict(body.definition)
        except Exception as exc:
            raise HTTPException(status_code=422, detail=str(exc))
        orchestrator.register_pipeline(pipeline)
        return {"pipeline": pipeline.to_dict()}

    @app.get("/pipelines/{pipeline_id}", tags=["pipelines"])
    async def get_pipeline(pipeline_id: str):
        try:
            return {"pipeline": orchestrator.get_pipeline(pipeline_id).to_dict()}
        except KeyError:
            raise HTTPException(status_code=404, detail="Pipeline not found")

    @app.post("/pipelines/{pipeline_id}/trigger", tags=["pipelines"])
    async def trigger_pipeline(pipeline_id: str, body: TriggerRequest):
        try:
            run = await orchestrator.trigger(pipeline_id, body.inputs)
        except KeyError:
            raise HTTPException(status_code=404, detail="Pipeline not found")
        return {"run": run.to_dict()}

    @app.get("/pipelines/{pipeline_id}/runs", tags=["pipelines"])
    async def list_runs(pipeline_id: str):
        return {"runs": orchestrator.list_runs(pipeline_id)}

    # ── Runs ───────────────────────────────────────────────────────────────────

    @app.get("/runs/{run_id}", tags=["runs"])
    async def get_run(run_id: str):
        try:
            return {"run": orchestrator.get_run(run_id).to_dict()}
        except KeyError:
            raise HTTPException(status_code=404, detail="Run not found")

    # ── Webhooks ───────────────────────────────────────────────────────────────

    @app.post("/webhooks/{pipeline_id}", tags=["webhooks"])
    async def webhook_trigger(pipeline_id: str, request: Request):
        try:
            pipeline = orchestrator.get_pipeline(pipeline_id)
        except KeyError:
            raise HTTPException(status_code=404, detail="Pipeline not found")

        # Validate webhook secret if set
        if pipeline.trigger.webhook_secret:
            provided = request.headers.get("X-Webhook-Secret", "")
            if provided != pipeline.trigger.webhook_secret:
                raise HTTPException(status_code=401, detail="Invalid webhook secret")

        body = await request.json() if request.headers.get("content-type") == "application/json" else {}
        run = await orchestrator.trigger(pipeline_id, body)
        return {"run_id": run.id, "status": run.status}

    # ── WebSocket run streaming ────────────────────────────────────────────────

    @app.websocket("/ws/runs/{run_id}")
    async def ws_run_status(websocket: WebSocket, run_id: str):
        await websocket.accept()
        import asyncio
        try:
            while True:
                try:
                    run = orchestrator.get_run(run_id)
                    await websocket.send_json(run.to_dict())
                    if run.status in ("success", "failed", "cancelled"):
                        break
                except KeyError:
                    await websocket.send_json({"error": "run not found"})
                    break
                await asyncio.sleep(0.5)
        except WebSocketDisconnect:
            pass

    # ── Global error handler ───────────────────────────────────────────────────

    @app.exception_handler(Exception)
    async def global_error_handler(request: Request, exc: Exception):
        logger.warning(f"Unhandled error: {exc}")
        return JSONResponse(status_code=500, content={"error": str(exc)})

    return app
