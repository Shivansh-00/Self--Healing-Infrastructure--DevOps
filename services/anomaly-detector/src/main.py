"""Anomaly Detector — FastAPI app with background Kafka consumer and enhanced ML pipeline."""

from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI
from prometheus_client import Gauge, make_asgi_app

from shared.health import router as health_router
from shared.kafka_utils import create_consumer, create_producer
from shared.logging import get_logger, setup_logging
from shared.middleware import RequestIdMiddleware, TimingMiddleware

from .config import settings
from .drift_monitor import DriftMonitor
from .engine import DetectionEngine
from .feedback import FeedbackLoop
from .inference import ABTestRouter, ONNXModelServer
from .inference.onnx_runtime import ModelType
from .models import IsolationForestModel, LSTMAutoencoderModel
from .preprocessing import OnlineNormalizer, StreamingFeatureExtractor

logger = get_logger(__name__)

CONSUMER_LAG = Gauge(
    "anomaly_detector_consumer_lag",
    "Kafka consumer group lag",
)


async def _consume_loop(application: FastAPI, engine: DetectionEngine) -> None:
    """Background loop: consume metrics from Kafka and run detection."""
    consumer = await create_consumer(
        settings,
        topic=settings.kafka_topic_metrics_raw,
        group_id=settings.consumer_group_id,
    )
    producer = application.state.kafka_producer

    try:
        async for msg in consumer:
            try:
                metric_data = msg.value
                await engine.process_metric(metric_data, producer)
                await consumer.commit()
            except Exception as exc:
                logger.error(
                    "metric_processing_error",
                    error=str(exc),
                    topic=msg.topic,
                    partition=msg.partition,
                    offset=msg.offset,
                )
    finally:
        await consumer.stop()


async def _feedback_evaluation_loop(engine: DetectionEngine) -> None:
    """Periodically evaluate pending predictions in the feedback loop."""
    feedback = engine.feedback_loop
    if feedback is None:
        return
    while True:
        try:
            await asyncio.sleep(60)
            evaluated = await feedback.evaluate_pending()
            if evaluated > 0:
                logger.info("feedback_evaluation_cycle", evaluated=evaluated)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logger.error("feedback_evaluation_error", error=str(exc))


def _try_load_onnx_models(onnx_server: ONNXModelServer) -> bool:
    """Attempt to load ONNX models from S3. Returns True if IF model loaded."""
    bucket = settings.model_s3_bucket

    # ONNX model keys (derived from the base keys)
    if_onnx_key = os.getenv(
        "ISOLATION_FOREST_ONNX_S3_KEY",
        "models/isolation_forest/latest/model.onnx",
    )
    lstm_onnx_key = os.getenv(
        "LSTM_AUTOENCODER_ONNX_S3_KEY",
        "models/lstm_autoencoder/latest/model.onnx",
    )

    loaded_if = False
    try:
        onnx_server.load_from_s3(
            ModelType.ISOLATION_FOREST, bucket, if_onnx_key,
        )
        loaded_if = True
    except Exception as exc:
        logger.warning("onnx_if_load_skipped", error=str(exc))

    try:
        onnx_server.load_from_s3(
            ModelType.LSTM_AUTOENCODER, bucket, lstm_onnx_key,
        )
    except Exception as exc:
        logger.warning("onnx_lstm_load_skipped", error=str(exc))

    return loaded_if


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manage startup/shutdown with enhanced pipeline initialization."""
    setup_logging(settings.service_name, settings.log_level)
    logger.info("starting_anomaly_detector", environment=settings.environment)

    loop = asyncio.get_event_loop()

    # --- Legacy models (always loaded) ---
    isolation_forest = IsolationForestModel()
    lstm_model = LSTMAutoencoderModel()

    await loop.run_in_executor(None, isolation_forest.load_from_s3)
    await loop.run_in_executor(None, lstm_model.load_from_s3)

    application.state.isolation_forest = isolation_forest
    application.state.lstm_model = lstm_model

    # --- Enhanced pipeline components ---
    onnx_server = ONNXModelServer()
    feature_extractor = StreamingFeatureExtractor()
    normalizer = OnlineNormalizer()
    ab_router = ABTestRouter(
        canary_percent=settings.canary_traffic_percent,
    )
    feedback_loop = FeedbackLoop()
    drift_monitor = DriftMonitor()

    # Attempt to load ONNX models (non-fatal if unavailable)
    onnx_loaded = await loop.run_in_executor(
        None, _try_load_onnx_models, onnx_server,
    )

    application.state.onnx_server = onnx_server
    application.state.feature_extractor = feature_extractor
    application.state.normalizer = normalizer
    application.state.ab_router = ab_router
    application.state.feedback_loop = feedback_loop
    application.state.drift_monitor = drift_monitor

    # --- Kafka producer ---
    producer = await create_producer(settings)
    application.state.kafka_producer = producer

    # --- Detection engine ---
    engine = DetectionEngine(
        isolation_forest,
        lstm_model,
        onnx_server=onnx_server if onnx_loaded else None,
        feature_extractor=feature_extractor,
        normalizer=normalizer,
        ab_router=ab_router,
        feedback_loop=feedback_loop,
        drift_monitor=drift_monitor,
    )
    application.state.engine = engine

    logger.info(
        "anomaly_detector_ready",
        mode=engine.enhanced_mode and "enhanced" or "legacy",
        onnx_loaded=onnx_loaded,
    )

    # --- Background tasks ---
    consumer_task = asyncio.create_task(_consume_loop(application, engine))
    feedback_task = asyncio.create_task(_feedback_evaluation_loop(engine))
    application.state.consumer_task = consumer_task
    application.state.feedback_task = feedback_task

    yield

    # Shutdown
    consumer_task.cancel()
    feedback_task.cancel()
    await asyncio.gather(consumer_task, feedback_task, return_exceptions=True)
    await producer.stop()
    logger.info("anomaly_detector_stopped")


app = FastAPI(
    title="Self-Healing Infrastructure — Anomaly Detector",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(TimingMiddleware)
app.add_middleware(RequestIdMiddleware)
app.include_router(health_router)

# Prometheus self-metrics
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


@app.get("/api/v1/models/status", tags=["models"])
async def model_status():
    """Return current model versions, health, and pipeline status."""
    engine: DetectionEngine = app.state.engine
    return engine.status()


@app.post("/api/v1/models/reload", tags=["models"])
async def reload_models():
    """Trigger a hot-reload of all ML models from S3."""
    loop = asyncio.get_event_loop()

    # Reload legacy models
    await loop.run_in_executor(None, app.state.isolation_forest.load_from_s3)
    await loop.run_in_executor(None, app.state.lstm_model.load_from_s3)

    # Reload ONNX models
    onnx_server: ONNXModelServer = app.state.onnx_server
    onnx_loaded = await loop.run_in_executor(
        None, _try_load_onnx_models, onnx_server,
    )

    # Recreate engine with all components
    engine = DetectionEngine(
        app.state.isolation_forest,
        app.state.lstm_model,
        onnx_server=onnx_server if onnx_loaded else None,
        feature_extractor=app.state.feature_extractor,
        normalizer=app.state.normalizer,
        ab_router=app.state.ab_router,
        feedback_loop=app.state.feedback_loop,
        drift_monitor=app.state.drift_monitor,
    )
    app.state.engine = engine

    return {
        "status": "reloaded",
        "mode": "enhanced" if engine.enhanced_mode else "legacy",
        "isolation_forest_version": app.state.isolation_forest.version,
        "lstm_version": app.state.lstm_model.version,
        "onnx_loaded": onnx_loaded,
    }


@app.get("/api/v1/engine/mode", tags=["engine"])
async def get_engine_mode():
    """Return current engine operational mode."""
    engine: DetectionEngine = app.state.engine
    return {"mode": "enhanced" if engine.enhanced_mode else "legacy"}


@app.post("/api/v1/engine/mode/{mode}", tags=["engine"])
async def set_engine_mode(mode: str):
    """Switch engine between 'enhanced' and 'legacy' modes."""
    engine: DetectionEngine = app.state.engine
    if mode == "enhanced":
        ok = engine.enable_enhanced_mode()
        return {"mode": "enhanced" if ok else "legacy", "success": ok}
    elif mode == "legacy":
        engine.disable_enhanced_mode()
        return {"mode": "legacy", "success": True}
    return {"error": f"Unknown mode: {mode}. Use 'enhanced' or 'legacy'."}


@app.get("/api/v1/ab-test/status", tags=["ab-test"])
async def ab_test_status():
    """Return current A/B test status and statistics."""
    router = app.state.ab_router
    if router is None:
        return {"active": False, "reason": "A/B router not configured"}
    return router.evaluate()


@app.post("/api/v1/ab-test/start", tags=["ab-test"])
async def ab_test_start():
    """Start a new A/B test between champion and canary models."""
    router = app.state.ab_router
    if router is None:
        return {"error": "A/B router not configured"}
    router.start_test()
    return {"status": "started", "canary_percent": settings.canary_traffic_percent}


@app.post("/api/v1/ab-test/stop", tags=["ab-test"])
async def ab_test_stop():
    """Stop the current A/B test."""
    router = app.state.ab_router
    if router is None:
        return {"error": "A/B router not configured"}
    router.stop_test()
    return {"status": "stopped"}


@app.get("/api/v1/feedback/stats", tags=["feedback"])
async def feedback_stats():
    """Return feedback loop statistics."""
    feedback = app.state.feedback_loop
    if feedback is None:
        return {"error": "Feedback loop not configured"}
    return {
        "stats": feedback._stats.to_dict(),
        "pending_predictions": len(feedback._pending),
    }


@app.get("/api/v1/drift/status", tags=["drift"])
async def drift_status():
    """Return drift monitoring status."""
    monitor = app.state.drift_monitor
    if monitor is None:
        return {"error": "Drift monitor not configured"}
    recent = monitor.recent_drift_events
    return {
        "metrics_monitored": len(monitor._observations),
        "baselines_loaded": len(monitor._baselines),
        "recent_drift_events": len(recent),
        "last_drift": recent[-1].__dict__ if recent else None,
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "src.main:app",
        host="0.0.0.0",
        port=settings.port,
        reload=settings.environment == "dev",
    )
