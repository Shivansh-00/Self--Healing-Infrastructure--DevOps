"""Cost Optimizer — FastAPI app with scheduled analysis."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

from croniter import croniter
from fastapi import FastAPI
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

from shared.health import router as health_router
from shared.logging import get_logger, setup_logging
from shared.middleware import RequestIdMiddleware, TimingMiddleware

from .analyzer import CostAnalyzer
from .autoscaler import AutoScalingEngine
from .capacity_planner import CapacityPlanner
from .config import settings
from .resource_optimizer import ResourceOptimizer
from .scheduler import DevScheduler

logger = get_logger(__name__)

ANALYSIS_RUNS = Counter(
    "cost_optimizer_analysis_runs_total",
    "Total cost analysis runs",
    ["status"],
)
ANALYSIS_DURATION = Histogram(
    "cost_optimizer_analysis_duration_seconds",
    "Duration of cost analysis runs",
)
ESTIMATED_SAVINGS = Gauge(
    "cost_optimizer_estimated_monthly_savings_usd",
    "Total estimated monthly savings from recommendations",
)


async def _scheduler_loop(application: FastAPI) -> None:
    """Background cron loop that runs cost analysis on schedule."""
    cron = croniter(settings.cron_schedule, datetime.now(timezone.utc))

    while True:
        next_run = cron.get_next(datetime)
        now = datetime.now(timezone.utc)
        sleep_seconds = max(0, (next_run - now).total_seconds())

        logger.info(
            "cost_optimizer_next_run",
            next_run=next_run.isoformat(),
            sleep_seconds=round(sleep_seconds),
        )
        await asyncio.sleep(sleep_seconds)

        # Run analysis
        await _run_analysis(application)

        # Enforce dev schedule
        loop = asyncio.get_event_loop()
        try:
            dev_results = await loop.run_in_executor(
                None, application.state.dev_scheduler.enforce_schedule
            )
            application.state.last_dev_schedule_results = dev_results
        except Exception as exc:
            logger.error("dev_schedule_error", error=str(exc))


async def _run_analysis(application: FastAPI) -> dict[str, Any]:
    """Execute the cost analysis."""
    logger.info("cost_analysis_starting")

    with ANALYSIS_DURATION.time():
        try:
            analyzer: CostAnalyzer = application.state.cost_analyzer
            report = await analyzer.run_full_analysis()

            savings = report.get("total_estimated_monthly_savings", 0)
            ESTIMATED_SAVINGS.set(savings)
            ANALYSIS_RUNS.labels(status="success").inc()

            application.state.last_report = report
            application.state.last_run = datetime.now(timezone.utc).isoformat()

            logger.info(
                "cost_analysis_complete",
                estimated_savings=savings,
            )
            return report
        except Exception as exc:
            ANALYSIS_RUNS.labels(status="error").inc()
            logger.error("cost_analysis_failed", error=str(exc))
            return {"error": str(exc)}


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manage startup and shutdown."""
    setup_logging(settings.service_name, settings.log_level)
    logger.info("starting_cost_optimizer", environment=settings.environment)

    application.state.cost_analyzer = CostAnalyzer()
    application.state.dev_scheduler = DevScheduler()
    application.state.autoscaler = AutoScalingEngine()
    application.state.resource_optimizer = ResourceOptimizer()
    application.state.capacity_planner = CapacityPlanner()
    application.state.last_report = None
    application.state.last_run = None
    application.state.last_dev_schedule_results = []
    application.state.last_capacity_report = None

    # Start async services
    await application.state.autoscaler.start()
    await application.state.resource_optimizer.start()
    await application.state.capacity_planner.start()

    # Start scheduler loop
    scheduler_task = asyncio.create_task(_scheduler_loop(application))
    application.state.scheduler_task = scheduler_task

    # Start autoscaler loop
    autoscaler_task = asyncio.create_task(_autoscaler_loop(application))
    application.state.autoscaler_task = autoscaler_task

    yield

    scheduler_task.cancel()
    autoscaler_task.cancel()
    await asyncio.gather(scheduler_task, autoscaler_task, return_exceptions=True)
    await application.state.autoscaler.stop()
    await application.state.resource_optimizer.stop()
    await application.state.capacity_planner.stop()
    logger.info("cost_optimizer_stopped")


app = FastAPI(
    title="Self-Healing Infrastructure — Cost Optimizer",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(TimingMiddleware)
app.add_middleware(RequestIdMiddleware)
app.include_router(health_router)

metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


@app.get("/api/v1/report", tags=["cost"])
async def get_report():
    """Get the latest cost analysis report."""
    return {
        "last_run": app.state.last_run,
        "report": app.state.last_report,
    }


@app.post("/api/v1/analyze", tags=["cost"])
async def trigger_analysis():
    """Trigger an on-demand cost analysis."""
    report = await _run_analysis(app)
    return {"status": "completed", "report": report}


@app.get("/api/v1/dev-schedule", tags=["scheduling"])
async def dev_schedule_status():
    """Get current dev environment scheduling status."""
    scheduler: DevScheduler = app.state.dev_scheduler
    return {
        "is_off_hours": scheduler.is_off_hours(),
        "dev_asgs": scheduler.get_dev_asgs(),
        "last_results": app.state.last_dev_schedule_results,
    }


@app.post("/api/v1/dev-schedule/enforce", tags=["scheduling"])
async def enforce_dev_schedule():
    """Manually enforce the dev environment schedule."""
    loop = asyncio.get_event_loop()
    results = await loop.run_in_executor(
        None, app.state.dev_scheduler.enforce_schedule
    )
    app.state.last_dev_schedule_results = results
    return {"results": results}


# ── Auto-scaler endpoints ────────────────────────────────────

@app.get("/api/v1/autoscaler/status", tags=["autoscaler"])
async def autoscaler_status():
    """Get current autoscaler status and recent decisions."""
    engine: AutoScalingEngine = app.state.autoscaler
    decisions = await engine.evaluate_all()
    return {
        "enabled": settings.autoscaler_enabled,
        "decisions": [d.model_dump(mode="json") for d in decisions],
        "history": [d.model_dump(mode="json") for d in engine.get_history(20)],
    }


@app.get("/api/v1/autoscaler/policy/{service_name}", tags=["autoscaler"])
async def get_scaling_policy(service_name: str):
    """Get the scaling policy for a service."""
    engine: AutoScalingEngine = app.state.autoscaler
    policy = engine.get_policy(service_name)
    if not policy:
        return {"error": f"No policy for {service_name}"}
    return policy.model_dump()


# ── Resource optimizer endpoints ─────────────────────────────

@app.get("/api/v1/resources/recommendations", tags=["resources"])
async def resource_recommendations():
    """Get resource right-sizing recommendations."""
    optimizer: ResourceOptimizer = app.state.resource_optimizer
    recs = await optimizer.analyze()
    return {
        "count": len(recs),
        "total_savings": sum(r.estimated_monthly_savings for r in recs),
        "recommendations": [
            {
                "service": r.service,
                "resource": r.resource_type.value,
                "action": r.action.value,
                "current": r.current_value,
                "recommended": r.recommended_value,
                "reason": r.reason,
                "savings": r.estimated_monthly_savings,
                "confidence": r.confidence,
            }
            for r in recs
        ],
    }


# ── Capacity planner endpoints ───────────────────────────────

@app.get("/api/v1/capacity/report", tags=["capacity"])
async def capacity_report():
    """Get the latest capacity forecast report."""
    planner: CapacityPlanner = app.state.capacity_planner
    report = await planner.generate_report()
    return {
        "generated_at": report.generated_at.isoformat(),
        "summary": report.summary,
        "forecasts": [
            {
                "resource": f.resource,
                "scope": f.scope,
                "utilization_pct": f.current_utilization_pct,
                "capacity_limit": f.capacity_limit,
                "growth_rate_per_day": f.growth_rate_per_day,
                "runway_days": f.runway_days,
                "confidence": f.confidence,
                "recommendation": f.recommendation,
                "forecast_points": f.forecast_points,
            }
            for f in report.forecasts
        ],
    }


# ── Autoscaler background loop ──────────────────────────────

async def _autoscaler_loop(application: FastAPI) -> None:
    """Continuously evaluate and apply scaling decisions."""
    engine: AutoScalingEngine = application.state.autoscaler

    while True:
        if settings.autoscaler_enabled:
            try:
                decisions = await engine.evaluate_all()
                for decision in decisions:
                    if decision.direction.value != "none" and await engine.can_scale(decision):
                        logger.info(
                            "scaling_decision",
                            service=decision.service_name,
                            direction=decision.direction.value,
                            current=decision.current_replicas,
                            desired=decision.desired_replicas,
                            reason=decision.reason,
                        )
                        engine.record_applied(decision)
            except Exception as exc:
                logger.error("autoscaler_loop_error", error=str(exc))

        await asyncio.sleep(settings.autoscaler_interval_seconds)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "src.main:app",
        host="0.0.0.0",
        port=settings.port,
        reload=settings.environment == "dev",
    )
