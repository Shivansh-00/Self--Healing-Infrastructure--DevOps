"""Chaos Engine — FastAPI application for chaos experiment orchestration."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

from fastapi import FastAPI, HTTPException
from prometheus_client import make_asgi_app

from shared.health import register_health_check, router as health_router
from shared.kafka_utils import create_producer, publish_event
from shared.logging import get_logger, setup_logging
from shared.middleware import RequestIdMiddleware, TimingMiddleware

from .config import settings
from .experiments import ExperimentRegistry
from .gameday import GameDayOrchestrator
from .reporter import ResilienceReporter
from .runner import ExperimentRunner
from .schemas import (
    ExperimentListResponse,
    ExperimentResult,
    GameDayListResponse,
    StartExperimentRequest,
    StartGameDayRequest,
)
from .steady_state import SteadyStateEngine

logger = get_logger(__name__)


# ── Lifespan ─────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manage startup / shutdown of chaos engine components."""
    setup_logging(settings.service_name, settings.log_level)
    logger.info("starting_chaos_engine", environment=settings.environment)

    # ── Kafka producer ───────────────────────────────────
    producer = await create_producer(settings)
    application.state.kafka_producer = producer

    # ── Core components ──────────────────────────────────
    registry = ExperimentRegistry()
    registry.load_from_directory(settings.experiments_dir)
    application.state.registry = registry
    logger.info(
        "experiments_loaded",
        count=len(registry.list_all()),
        directory=settings.experiments_dir,
    )

    steady_state = SteadyStateEngine()
    await steady_state.start()
    application.state.steady_state = steady_state

    runner = ExperimentRunner(registry=registry, steady_state=steady_state)
    application.state.runner = runner

    reporter = ResilienceReporter()
    await reporter.start()
    application.state.reporter = reporter

    orchestrator = GameDayOrchestrator(runner=runner, steady_state=steady_state)
    application.state.orchestrator = orchestrator

    # ── In-memory stores ─────────────────────────────────
    application.state.experiment_results: dict[UUID, ExperimentResult] = {}
    application.state.gameday_runs: dict[UUID, Any] = {}

    # ── Health check ─────────────────────────────────────
    async def _health() -> bool:
        return len(registry.list_all()) > 0

    register_health_check(application, _health)

    logger.info("chaos_engine_ready")
    yield

    # ── Shutdown ─────────────────────────────────────────
    await reporter.stop()
    await steady_state.stop()
    await producer.stop()
    logger.info("chaos_engine_stopped")


# ── App ──────────────────────────────────────────────────────

app = FastAPI(
    title="Self-Healing Infrastructure — Chaos Engine",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(TimingMiddleware)
app.add_middleware(RequestIdMiddleware)
app.include_router(health_router)

metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


# ── Experiment endpoints ─────────────────────────────────────

@app.get("/api/v1/experiments", response_model=ExperimentListResponse, tags=["experiments"])
async def list_experiments():
    """List all registered chaos experiment definitions."""
    registry: ExperimentRegistry = app.state.registry
    experiments = registry.list_all()
    return ExperimentListResponse(experiments=experiments, total=len(experiments))


@app.get("/api/v1/experiments/{name}", tags=["experiments"])
async def get_experiment(name: str):
    """Get a single experiment definition by name."""
    registry: ExperimentRegistry = app.state.registry
    defn = registry.get(name)
    if not defn:
        raise HTTPException(status_code=404, detail=f"Experiment '{name}' not found")
    return defn


@app.post("/api/v1/experiments/run", tags=["experiments"])
async def run_experiment(request: StartExperimentRequest):
    """Start a chaos experiment execution."""
    registry: ExperimentRegistry = app.state.registry
    runner: ExperimentRunner = app.state.runner
    reporter: ResilienceReporter = app.state.reporter

    defn = registry.get(request.experiment_name)
    if not defn:
        raise HTTPException(
            status_code=404,
            detail=f"Experiment '{request.experiment_name}' not found",
        )

    async def _run_and_score():
        result = await runner.run(defn)
        await reporter.score(result)
        app.state.experiment_results[result.run.run_id] = result
        # Publish to Kafka
        await _publish_result(result)

    asyncio.create_task(_run_and_score())

    return {
        "status": "started",
        "experiment_name": request.experiment_name,
        "message": "Experiment execution started in background",
    }


@app.get("/api/v1/results", tags=["results"])
async def list_results():
    """List all experiment results."""
    results: dict[UUID, ExperimentResult] = app.state.experiment_results
    return {
        "results": [
            {
                "run_id": str(r.run.run_id),
                "experiment_name": r.run.experiment_name,
                "status": r.run.status.value,
                "score": r.score.overall_score,
                "grade": r.score.grade.value,
                "started_at": r.run.started_at.isoformat() if r.run.started_at else None,
            }
            for r in results.values()
        ],
        "total": len(results),
    }


@app.get("/api/v1/results/{run_id}", tags=["results"])
async def get_result(run_id: UUID):
    """Get detailed result for a specific experiment run."""
    results: dict[UUID, ExperimentResult] = app.state.experiment_results
    result = results.get(run_id)
    if not result:
        raise HTTPException(status_code=404, detail=f"Result for run '{run_id}' not found")

    reporter: ResilienceReporter = app.state.reporter
    return reporter.generate_report(result)


@app.post("/api/v1/experiments/{run_id}/abort", tags=["experiments"])
async def abort_experiment(run_id: UUID):
    """Abort a running experiment."""
    runner: ExperimentRunner = app.state.runner
    results: dict[UUID, ExperimentResult] = app.state.experiment_results

    result = results.get(run_id)
    if not result:
        raise HTTPException(status_code=404, detail=f"Run '{run_id}' not found")

    await runner.abort(result.run)
    return {"status": "aborted", "run_id": str(run_id)}


# ── Steady-State endpoints ──────────────────────────────────

@app.post("/api/v1/steady-state/check", tags=["steady-state"])
async def check_steady_state():
    """Run an on-demand steady-state check using default probes."""
    steady_state: SteadyStateEngine = app.state.steady_state
    result = await steady_state.check()
    return result.model_dump()


# ── GameDay endpoints ────────────────────────────────────────

@app.get("/api/v1/gamedays/plans", response_model=GameDayListResponse, tags=["gamedays"])
async def list_gameday_plans():
    """List available GameDay plans (built-in + custom)."""
    orchestrator: GameDayOrchestrator = app.state.orchestrator
    plans = orchestrator.list_plans()
    return GameDayListResponse(plans=plans, total=len(plans))


@app.post("/api/v1/gamedays/run", tags=["gamedays"])
async def run_gameday(request: StartGameDayRequest):
    """Start a GameDay execution."""
    orchestrator: GameDayOrchestrator = app.state.orchestrator
    plan = orchestrator.get_plan(request.plan_name)
    if not plan:
        raise HTTPException(
            status_code=404,
            detail=f"GameDay plan '{request.plan_name}' not found",
        )

    async def _run_gameday():
        gd_run = await orchestrator.run_gameday(plan)
        app.state.gameday_runs[gd_run.gameday_id] = gd_run
        # Store individual experiment results too
        for er in gd_run.experiment_results:
            app.state.experiment_results[er.run.run_id] = er

    asyncio.create_task(_run_gameday())

    return {
        "status": "started",
        "plan_name": request.plan_name,
        "message": "GameDay execution started in background",
    }


@app.get("/api/v1/gamedays", tags=["gamedays"])
async def list_gameday_runs():
    """List all GameDay run results."""
    runs: dict[UUID, Any] = app.state.gameday_runs
    return {
        "runs": [
            {
                "gameday_id": str(gd.gameday_id),
                "plan_name": gd.plan_name,
                "status": gd.status.value,
                "experiments_run": len(gd.experiment_results),
                "aggregate_score": gd.aggregate_score.overall_score if gd.aggregate_score else None,
                "started_at": gd.started_at.isoformat() if gd.started_at else None,
            }
            for gd in runs.values()
        ],
        "total": len(runs),
    }


@app.get("/api/v1/gamedays/{gameday_id}", tags=["gamedays"])
async def get_gameday_run(gameday_id: UUID):
    """Get detailed result for a specific GameDay run."""
    runs: dict[UUID, Any] = app.state.gameday_runs
    gd_run = runs.get(gameday_id)
    if not gd_run:
        raise HTTPException(
            status_code=404, detail=f"GameDay run '{gameday_id}' not found",
        )
    return gd_run.model_dump()


@app.post("/api/v1/gamedays/{gameday_id}/abort", tags=["gamedays"])
async def abort_gameday(gameday_id: UUID):
    """Abort a running GameDay."""
    orchestrator: GameDayOrchestrator = app.state.orchestrator
    runs: dict[UUID, Any] = app.state.gameday_runs

    gd_run = runs.get(gameday_id)
    if not gd_run:
        raise HTTPException(
            status_code=404, detail=f"GameDay run '{gameday_id}' not found",
        )

    await orchestrator.abort_gameday(gd_run.gameday_id)
    return {"status": "aborted", "gameday_id": str(gameday_id)}


# ── Helpers ──────────────────────────────────────────────────

async def _publish_result(result: ExperimentResult) -> None:
    """Publish experiment result to Kafka."""
    producer = app.state.kafka_producer
    if producer is None:
        return
    try:
        payload = {
            "run_id": str(result.run.run_id),
            "experiment_name": result.run.experiment_name,
            "experiment_type": result.run.experiment_type.value,
            "status": result.run.status.value,
            "score": result.score.overall_score,
            "grade": result.score.grade.value,
            "started_at": result.run.started_at.isoformat() if result.run.started_at else None,
            "completed_at": result.run.completed_at.isoformat() if result.run.completed_at else None,
        }
        await publish_event(
            producer,
            topic=settings.kafka_topic_chaos_results,
            key=result.run.experiment_name,
            value=payload,
        )
    except Exception as exc:
        logger.error("kafka_publish_error", error=str(exc))
