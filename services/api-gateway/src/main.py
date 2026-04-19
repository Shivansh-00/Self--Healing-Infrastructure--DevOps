"""API Gateway — FastAPI application entry point."""

from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI
from prometheus_client import make_asgi_app

from shared.database import DatabaseManager
from shared.health import router as health_router
from shared.kafka_utils import create_producer
from shared.logging import get_logger, setup_logging
from shared.middleware import RequestIdMiddleware, TimingMiddleware
from shared.redis_utils import create_redis_pool

from .config import settings
from .routers import actions, anomalies, health, policies

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manage startup/shutdown of connections."""
    setup_logging(settings.service_name, settings.log_level)
    logger.info(
        "starting_api_gateway",
        environment=settings.environment,
        port=settings.port,
    )

    # Database
    db = DatabaseManager(settings)
    await db.init_db()
    application.state.db = db

    # Redis
    redis_pool = await create_redis_pool(settings)
    application.state.redis = redis_pool

    # Kafka producer
    producer = await create_producer(settings)
    application.state.kafka_producer = producer

    yield

    # Shutdown
    await producer.stop()
    await redis_pool.aclose()
    await db.close()
    logger.info("api_gateway_stopped")


app = FastAPI(
    title="Self-Healing Infrastructure — API Gateway",
    description="Central API for the AI-driven self-healing cloud infrastructure system",
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
)

# Middleware (order matters — outermost first)
app.add_middleware(TimingMiddleware)
app.add_middleware(RequestIdMiddleware)

# Health probes (unauthenticated)
app.include_router(health_router)

# Authenticated API routes
app.include_router(health.router)
app.include_router(anomalies.router)
app.include_router(actions.router)
app.include_router(policies.router)

# Prometheus metrics endpoint
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "src.main:app",
        host="0.0.0.0",
        port=settings.port,
        reload=settings.environment == "dev",
    )
