"""Notification Service — FastAPI app with Kafka consumer."""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from prometheus_client import Counter, make_asgi_app

from shared.health import router as health_router
from shared.kafka_utils import create_consumer
from shared.logging import get_logger, setup_logging
from shared.middleware import RequestIdMiddleware, TimingMiddleware
from shared.redis_utils import create_redis_pool

from .config import settings
from .router import NotificationRouter

logger = get_logger(__name__)

NOTIFICATIONS_SENT = Counter(
    "notifications_sent_total",
    "Total notifications sent",
    ["channel", "severity"],
)
NOTIFICATIONS_DEDUPED = Counter(
    "notifications_deduped_total",
    "Notifications suppressed by dedup",
)


async def _consume_loop(application: FastAPI) -> None:
    """Background loop: consume notification events from Kafka."""
    consumer = await create_consumer(
        settings,
        topic=settings.kafka_topic_notifications,
        group_id=settings.consumer_group_id,
    )
    notification_router: NotificationRouter = application.state.notification_router

    try:
        async for msg in consumer:
            try:
                data = msg.value

                # Handle events from both anomaly detector and healing controller
                payload = _extract_payload(data)
                sent_channels = await notification_router.route(payload)

                if not sent_channels:
                    NOTIFICATIONS_DEDUPED.inc()
                else:
                    for ch in sent_channels:
                        NOTIFICATIONS_SENT.labels(
                            channel=ch,
                            severity=payload.get("severity", "info"),
                        ).inc()

                await consumer.commit()
            except Exception as exc:
                logger.error(
                    "notification_processing_error",
                    error=str(exc),
                    offset=msg.offset,
                )
    finally:
        await consumer.stop()


def _extract_payload(data: dict) -> dict:
    """Normalize incoming Kafka events into a notification payload."""
    # From healing controller
    if "anomaly_event" in data:
        event = data["anomaly_event"]
        return {
            "anomaly_type": event.get("anomaly_type", "UNKNOWN"),
            "severity": event.get("severity", "info"),
            "service": event.get("target_service", "unknown"),
            "confidence": event.get("confidence", 0),
            "current_value": event.get("current_value"),
            "timestamp": event.get("timestamp", ""),
            "policy_name": data.get("policy_name"),
            "action": data.get("action"),
        }

    # Direct anomaly event
    return {
        "anomaly_type": data.get("anomaly_type", "UNKNOWN"),
        "severity": data.get("severity", "info"),
        "service": data.get("target_service", "unknown"),
        "confidence": data.get("confidence", 0),
        "current_value": data.get("current_value"),
        "timestamp": data.get("timestamp", ""),
    }


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manage startup and shutdown."""
    setup_logging(settings.service_name, settings.log_level)
    logger.info("starting_notification_service", environment=settings.environment)

    # Redis for dedup
    redis_pool = await create_redis_pool(settings)
    application.state.redis_pool = redis_pool

    # Notification router
    notification_router = NotificationRouter(redis_pool=redis_pool)
    application.state.notification_router = notification_router

    # Consumer loop
    consumer_task = asyncio.create_task(_consume_loop(application))
    application.state.consumer_task = consumer_task

    yield

    # Shutdown
    consumer_task.cancel()
    await asyncio.gather(consumer_task, return_exceptions=True)
    if redis_pool:
        await redis_pool.close()
    logger.info("notification_service_stopped")


app = FastAPI(
    title="Self-Healing Infrastructure — Notification Service",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(TimingMiddleware)
app.add_middleware(RequestIdMiddleware)
app.include_router(health_router)

# Prometheus self-metrics
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


@app.get("/api/v1/routes", tags=["config"])
async def list_routes():
    """Show current routing rules."""
    from .router import ROUTING_RULES

    return {"routes": ROUTING_RULES}


@app.post("/api/v1/test", tags=["test"])
async def send_test_notification(payload: dict):
    """Send a test notification to verify channel configuration."""
    sent = await app.state.notification_router.route(payload)
    return {"sent_to": sent}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "src.main:app",
        host="0.0.0.0",
        port=settings.port,
        reload=settings.environment == "dev",
    )
