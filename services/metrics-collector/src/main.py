"""Metrics Collector — FastAPI application with background scraping tasks."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, make_asgi_app

from shared.health import router as health_router
from shared.kafka_utils import create_producer, publish_event
from shared.logging import get_logger, setup_logging
from shared.middleware import RequestIdMiddleware, TimingMiddleware
from shared.schemas import MetricEvent

from .cloudwatch_scraper import scrape_cloudwatch
from .config import settings
from .prometheus_scraper import scrape_prometheus

logger = get_logger(__name__)

# Prometheus self-metrics
METRICS_PRODUCED = Counter(
    "metrics_collector_events_produced_total",
    "Total metric events produced to Kafka",
    ["source"],
)
SCRAPE_DURATION = Histogram(
    "metrics_collector_scrape_duration_seconds",
    "Time spent scraping metrics",
    ["source"],
)


async def _prometheus_loop(app_instance: FastAPI) -> None:
    """Background loop: scrape Prometheus at configured interval."""
    import httpx

    async with httpx.AsyncClient(timeout=10.0) as client:
        while True:
            try:
                with SCRAPE_DURATION.labels(source="prometheus").time():
                    events = await scrape_prometheus(client)

                producer = app_instance.state.kafka_producer
                for event in events:
                    key = f"prometheus:{event.metric_name}:{event.labels.get('service', 'unknown')}"
                    await publish_event(
                        producer,
                        settings.kafka_topic_metrics_raw,
                        event.model_dump(mode="json"),
                        key=key,
                    )
                METRICS_PRODUCED.labels(source="prometheus").inc(len(events))
            except Exception as exc:
                logger.error("prometheus_loop_error", error=str(exc))

            await asyncio.sleep(settings.prometheus_scrape_interval_seconds)


async def _cloudwatch_loop(app_instance: FastAPI) -> None:
    """Background loop: scrape CloudWatch at configured interval."""
    loop = asyncio.get_event_loop()
    while True:
        try:
            with SCRAPE_DURATION.labels(source="cloudwatch").time():
                events = await loop.run_in_executor(None, scrape_cloudwatch)

            producer = app_instance.state.kafka_producer
            for event in events:
                key = f"cloudwatch:{event.metric_name}:{event.labels.get('namespace', 'unknown')}"
                await publish_event(
                    producer,
                    settings.kafka_topic_metrics_raw,
                    event.model_dump(mode="json"),
                    key=key,
                )
            METRICS_PRODUCED.labels(source="cloudwatch").inc(len(events))
        except Exception as exc:
            logger.error("cloudwatch_loop_error", error=str(exc))

        await asyncio.sleep(settings.cloudwatch_scrape_interval_seconds)


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manage startup/shutdown."""
    setup_logging(settings.service_name, settings.log_level)
    logger.info("starting_metrics_collector", environment=settings.environment)

    # Kafka producer
    producer = await create_producer(settings)
    application.state.kafka_producer = producer

    # Start background scraping tasks
    tasks = [
        asyncio.create_task(_prometheus_loop(application)),
        asyncio.create_task(_cloudwatch_loop(application)),
    ]
    application.state.background_tasks = tasks

    yield

    # Shutdown
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await producer.stop()
    logger.info("metrics_collector_stopped")


app = FastAPI(
    title="Self-Healing Infrastructure — Metrics Collector",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(TimingMiddleware)
app.add_middleware(RequestIdMiddleware)
app.include_router(health_router)

# Prometheus self-metrics
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


class PushMetricRequest(BaseModel):
    """Schema for push-based metric ingestion."""
    metrics: list[MetricEvent]


@app.post("/api/v1/metrics/push", status_code=202, tags=["metrics"])
async def push_metrics(body: PushMetricRequest, request: Request):
    """Accept push-based metrics from custom applications."""
    producer = request.app.state.kafka_producer
    for event in body.metrics:
        key = f"push:{event.metric_name}:{event.labels.get('service', 'unknown')}"
        await publish_event(
            producer,
            settings.kafka_topic_metrics_raw,
            event.model_dump(mode="json"),
            key=key,
        )
    METRICS_PRODUCED.labels(source="push").inc(len(body.metrics))
    return {"accepted": len(body.metrics)}


@app.get("/api/v1/metrics/status", tags=["metrics"])
async def metrics_status():
    """Return current scraping status and stats."""
    return {
        "service": settings.service_name,
        "prometheus_url": settings.prometheus_url,
        "prometheus_interval_s": settings.prometheus_scrape_interval_seconds,
        "cloudwatch_interval_s": settings.cloudwatch_scrape_interval_seconds,
        "cloudwatch_namespaces": settings.cw_namespace_list,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "src.main:app",
        host="0.0.0.0",
        port=settings.port,
        reload=settings.environment == "dev",
    )
