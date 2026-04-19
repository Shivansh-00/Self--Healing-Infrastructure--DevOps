"""
Anomaly detection engine — consumes metrics, runs models, produces anomalies.

Integrates:
  - StreamingFeatureExtractor + OnlineNormalizer for real-time feature pipelines
  - ONNXModelServer for high-performance inference (with fallback to legacy models)
  - ABTestRouter for champion/canary traffic splitting
  - FeedbackLoop for outcome tracking and retrain signals
  - DriftMonitor for data distribution shift detection
"""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import numpy as np
from prometheus_client import Counter, Histogram

from shared.kafka_utils import publish_event
from shared.logging import get_logger
from shared.schemas import AnomalyEvent, AnomalyType, PredictionInfo, Severity

from .config import settings
from .drift_monitor import DriftMonitor
from .feedback import FeedbackLoop
from .inference import ABTestRouter, ONNXModelServer
from .inference.ab_router import Variant
from .inference.onnx_runtime import ModelType
from .models import IsolationForestModel, LSTMAutoencoderModel
from .preprocessing import OnlineNormalizer, StreamingFeatureExtractor

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------
ANOMALIES_DETECTED = Counter(
    "anomaly_detector_anomalies_total",
    "Total anomalies detected",
    ["model", "severity"],
)
DETECTION_LATENCY = Histogram(
    "anomaly_detector_inference_seconds",
    "Model inference latency",
    ["model"],
)
ENGINE_METRICS_PROCESSED = Counter(
    "anomaly_detector_metrics_processed_total",
    "Total metric events processed by the engine",
)
ENGINE_FEATURE_EXTRACT_LATENCY = Histogram(
    "anomaly_detector_feature_extraction_seconds",
    "Feature extraction latency",
)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
SEVERITY_THRESHOLDS = {
    "critical": 0.9,
    "warning": 0.7,
    "info": 0.5,
}

METRIC_ANOMALY_MAP: dict[str, AnomalyType] = {
    "http_error_rate": AnomalyType.HIGH_ERROR_RATE,
    "http_request_duration_seconds": AnomalyType.HIGH_LATENCY,
    "container_cpu_usage": AnomalyType.HIGH_CPU,
    "node_cpu_utilisation": AnomalyType.HIGH_CPU,
    "container_memory_usage": AnomalyType.HIGH_MEMORY,
    "node_memory_utilisation": AnomalyType.HIGH_MEMORY,
    "DatabaseConnections": AnomalyType.CONNECTION_SPIKE,
    "CurrConnections": AnomalyType.CONNECTION_SPIKE,
    "FreeStorageSpace": AnomalyType.DISK_PRESSURE,
    "KafkaDataLogsDiskUsed": AnomalyType.DISK_PRESSURE,
}


def _determine_severity(confidence: float) -> Severity:
    """Map confidence score to severity level."""
    if confidence >= SEVERITY_THRESHOLDS["critical"]:
        return Severity.CRITICAL
    elif confidence >= SEVERITY_THRESHOLDS["warning"]:
        return Severity.WARNING
    return Severity.INFO


class DetectionEngine:
    """
    Orchestrates ML models for anomaly detection with full production pipeline.

    Supports two operational modes:
      - **Enhanced mode** (default when ONNX models are available): Uses
        StreamingFeatureExtractor → OnlineNormalizer → ONNXModelServer with
        A/B testing, feedback loops, and drift monitoring.
      - **Legacy mode** (fallback): Uses the original sklearn/keras models
        directly with simple feature construction.
    """

    def __init__(
        self,
        isolation_forest: IsolationForestModel,
        lstm_model: LSTMAutoencoderModel,
        *,
        onnx_server: ONNXModelServer | None = None,
        feature_extractor: StreamingFeatureExtractor | None = None,
        normalizer: OnlineNormalizer | None = None,
        ab_router: ABTestRouter | None = None,
        feedback_loop: FeedbackLoop | None = None,
        drift_monitor: DriftMonitor | None = None,
    ):
        # Legacy models (always available as fallback)
        self.isolation_forest = isolation_forest
        self.lstm_model = lstm_model

        # Enhanced pipeline components (optional)
        self._onnx_server = onnx_server
        self._feature_extractor = feature_extractor or StreamingFeatureExtractor()
        self._normalizer = normalizer or OnlineNormalizer()
        self._ab_router = ab_router
        self._feedback_loop = feedback_loop
        self._drift_monitor = drift_monitor

        # Time-series buffer for legacy path
        self._time_series_buffer: dict[str, list[tuple[datetime, float]]] = defaultdict(list)

        # Track whether enhanced mode is fully available
        self._enhanced_mode = (
            onnx_server is not None
            and onnx_server.is_loaded(ModelType.ISOLATION_FOREST)
        )

        logger.info(
            "detection_engine_initialized",
            mode="enhanced" if self._enhanced_mode else "legacy",
            has_onnx=onnx_server is not None,
            has_ab_router=ab_router is not None,
            has_feedback=feedback_loop is not None,
            has_drift_monitor=drift_monitor is not None,
        )

    # ------------------------------------------------------------------
    # Properties
    # ------------------------------------------------------------------

    @property
    def enhanced_mode(self) -> bool:
        return self._enhanced_mode

    @property
    def feedback_loop(self) -> FeedbackLoop | None:
        return self._feedback_loop

    @property
    def drift_monitor(self) -> DriftMonitor | None:
        return self._drift_monitor

    @property
    def ab_router(self) -> ABTestRouter | None:
        return self._ab_router

    # ------------------------------------------------------------------
    # Legacy path helpers
    # ------------------------------------------------------------------

    def _buffer_metric(self, metric_key: str, timestamp: datetime, value: float) -> None:
        buf = self._time_series_buffer[metric_key]
        buf.append((timestamp, value))
        if len(buf) > settings.time_window_size:
            self._time_series_buffer[metric_key] = buf[-settings.time_window_size:]

    def _get_window(self, metric_key: str) -> np.ndarray | None:
        buf = self._time_series_buffer.get(metric_key, [])
        if len(buf) < settings.time_window_size:
            return None
        values = [v for _, v in buf[-settings.time_window_size:]]
        return np.array(values, dtype=np.float32).reshape(-1, 1)

    # ------------------------------------------------------------------
    # Main processing
    # ------------------------------------------------------------------

    async def process_metric(
        self, metric_data: dict, producer
    ) -> AnomalyEvent | None:
        """
        Process a single metric event through the anomaly detection pipeline.

        Routes to enhanced (ONNX + streaming features) or legacy path
        depending on model availability.
        """
        metric_name = metric_data.get("metric_name", "")
        labels = metric_data.get("labels", {})
        value = float(metric_data.get("value", 0))
        timestamp = datetime.fromisoformat(
            metric_data.get("timestamp", datetime.now(timezone.utc).isoformat())
        )
        service = labels.get(
            "service", labels.get("pod", labels.get("namespace", "unknown"))
        )
        metric_key = f"{metric_name}:{service}"

        ENGINE_METRICS_PROCESSED.inc()

        # Always ingest into streaming feature extractor (builds history)
        self._feature_extractor.ingest(metric_key, timestamp, value)

        # Feed drift monitor
        if self._drift_monitor is not None:
            self._drift_monitor.observe(metric_key, value)

        # Route to appropriate inference path
        if self._enhanced_mode:
            return await self._process_enhanced(
                metric_name, metric_key, service, labels, value, timestamp, producer,
            )
        return await self._process_legacy(
            metric_name, metric_key, service, labels, value, timestamp, producer,
        )

    # ------------------------------------------------------------------
    # Enhanced inference path (ONNX + streaming features + A/B testing)
    # ------------------------------------------------------------------

    async def _process_enhanced(
        self,
        metric_name: str,
        metric_key: str,
        service: str,
        labels: dict,
        value: float,
        timestamp: datetime,
        producer,
    ) -> AnomalyEvent | None:
        """Run inference through the full enhanced pipeline."""
        assert self._onnx_server is not None

        # --- Feature extraction ---
        t0 = time.monotonic()
        features = self._feature_extractor.compute_features(metric_key)
        if features is None:
            # Not enough data yet — fall back to legacy
            return await self._process_legacy(
                metric_name, metric_key, service, labels, value, timestamp, producer,
            )

        # Add cross-metric features
        cross_features = self._feature_extractor.get_cross_metric_features(
            service, metric_name,
        )
        features.update(cross_features)

        # Normalize
        self._normalizer.partial_fit(features)
        normed_features = self._normalizer.transform(features)
        ENGINE_FEATURE_EXTRACT_LATENCY.observe(time.monotonic() - t0)

        # Feed normalized features to drift monitor
        if self._drift_monitor is not None:
            for feat_name, feat_val in normed_features.items():
                self._drift_monitor.observe(f"feature:{feat_name}", feat_val)
            # Periodic drift check on the raw metric
            drift_result = self._drift_monitor.check(metric_key)
            if drift_result and drift_result.is_drifted:
                logger.warning(
                    "data_drift_detected",
                    metric_key=metric_key,
                    p_value=drift_result.p_value,
                    psi=drift_result.psi_score,
                )

        # --- A/B routing ---
        variant = Variant.CHAMPION
        if self._ab_router is not None:
            variant = self._ab_router.route(metric_key)

        # --- Isolation Forest (ONNX) ---
        feature_array = np.array(list(normed_features.values()), dtype=np.float32)
        t_if = time.monotonic()

        with DETECTION_LATENCY.labels(model="isolation_forest").time():
            if_result = self._onnx_server.predict_isolation_forest(
                feature_array,
                threshold=settings.isolation_forest_threshold,
            )
        if_latency_ms = (time.monotonic() - t_if) * 1000

        # --- LSTM Autoencoder (ONNX) ---
        lstm_result = None
        lstm_latency_ms = 0.0
        lstm_window = self._feature_extractor.compute_lstm_window(
            metric_key, window_size=settings.time_window_size,
        )
        if lstm_window is not None:
            t_lstm = time.monotonic()
            with DETECTION_LATENCY.labels(model="lstm_autoencoder").time():
                lstm_result = self._onnx_server.predict_lstm_autoencoder(
                    lstm_window,
                    sigma=settings.lstm_reconstruction_sigma,
                )
            lstm_latency_ms = (time.monotonic() - t_lstm) * 1000

        # Record A/B test prediction
        if self._ab_router is not None:
            self._ab_router.record_prediction(
                variant=variant,
                score=if_result.score,
                is_anomaly=if_result.is_anomaly,
                latency_ms=if_latency_ms,
            )

        # --- Ensemble decision ---
        if_anomaly = if_result.is_anomaly
        if_score = if_result.score
        lstm_anomaly = lstm_result.is_anomaly if lstm_result else False
        lstm_error = lstm_result.score if lstm_result else 0.0

        is_anomaly = if_anomaly or lstm_anomaly
        if not is_anomaly:
            return None

        confidence = max(if_score, lstm_error)
        detection_model = "isolation_forest" if if_score >= lstm_error else "lstm_autoencoder"
        if if_anomaly and lstm_anomaly:
            detection_model = "ensemble"
            confidence = (if_score + lstm_error) / 2

        # Build recent values from the feature extractor buffer
        buf_len = self._feature_extractor.buffer_length(metric_key)
        recent_count = min(buf_len, 10)
        buf = self._feature_extractor._buffers.get(metric_key)
        recent_values = (
            [p.value for p in list(buf._buf)[-recent_count:]]
            if buf and recent_count > 0
            else [value]
        )

        anomaly_type = METRIC_ANOMALY_MAP.get(metric_name, AnomalyType.CUSTOM)
        severity = _determine_severity(confidence)

        event = AnomalyEvent(
            event_id=uuid4(),
            timestamp=datetime.now(timezone.utc),
            anomaly_type=anomaly_type,
            severity=severity,
            source_metric=metric_name,
            target_service=service,
            target_namespace=labels.get("namespace", "default"),
            detection_model=detection_model,
            confidence=round(confidence, 4),
            current_value=value,
            expected_range={
                "min": 0.0,
                "max": float(np.mean(recent_values) * 2),
            },
            context={
                "last_10_values": recent_values,
                "isolation_forest_score": round(if_score, 4),
                "lstm_reconstruction_error": round(lstm_error, 4),
                "variant": variant.value,
                "inference_mode": "onnx",
                "if_model_version": if_result.model_version,
                "lstm_model_version": (
                    lstm_result.model_version if lstm_result else "n/a"
                ),
                "feature_count": len(normed_features),
            },
            prediction=PredictionInfo(
                will_breach_slo=lstm_anomaly,
                estimated_time_to_breach=None,
            ),
        )

        ANOMALIES_DETECTED.labels(model=detection_model, severity=severity.value).inc()

        # Record in feedback loop
        if self._feedback_loop is not None:
            self._feedback_loop.record_prediction(
                event_id=event.event_id,
                detection_time=event.timestamp,
                anomaly_type=anomaly_type.value,
                service=service,
                confidence=confidence,
                detection_model=detection_model,
            )

        # Publish to Kafka
        await publish_event(
            producer,
            settings.kafka_topic_anomalies,
            event.model_dump(mode="json"),
            key=f"{anomaly_type.value}:{service}",
        )

        logger.warning(
            "anomaly_detected",
            anomaly_type=anomaly_type.value,
            severity=severity.value,
            service=service,
            metric=metric_name,
            confidence=confidence,
            model=detection_model,
            mode="enhanced",
            variant=variant.value,
        )

        return event

    # ------------------------------------------------------------------
    # Legacy inference path (sklearn/keras models, simple features)
    # ------------------------------------------------------------------

    async def _process_legacy(
        self,
        metric_name: str,
        metric_key: str,
        service: str,
        labels: dict,
        value: float,
        timestamp: datetime,
        producer,
    ) -> AnomalyEvent | None:
        """Original inference path using sklearn/keras models directly."""
        # Buffer for LSTM
        self._buffer_metric(metric_key, timestamp, value)

        # --- Isolation Forest (real-time) ---
        buf = self._time_series_buffer.get(metric_key, [])
        recent_values = [v for _, v in buf[-10:]] if len(buf) >= 10 else [value]
        features = np.array(
            recent_values + [0.0] * (10 - len(recent_values)), dtype=np.float32
        )

        with DETECTION_LATENCY.labels(model="isolation_forest").time():
            if_score, if_anomaly = self.isolation_forest.predict(features)

        # --- LSTM Autoencoder (predictive) ---
        lstm_anomaly = False
        lstm_error = 0.0
        predicted_time = None

        window = self._get_window(metric_key)
        if window is not None:
            with DETECTION_LATENCY.labels(model="lstm_autoencoder").time():
                lstm_error, lstm_anomaly, predicted_time = self.lstm_model.predict(window)
                self.lstm_model.update_stats(lstm_error)

        # --- Ensemble decision ---
        is_anomaly = if_anomaly or lstm_anomaly
        if not is_anomaly:
            return None

        confidence = max(if_score, lstm_error)
        detection_model = "isolation_forest" if if_score >= lstm_error else "lstm_autoencoder"
        if if_anomaly and lstm_anomaly:
            detection_model = "ensemble"
            confidence = (if_score + lstm_error) / 2

        anomaly_type = METRIC_ANOMALY_MAP.get(metric_name, AnomalyType.CUSTOM)
        severity = _determine_severity(confidence)

        event = AnomalyEvent(
            event_id=uuid4(),
            timestamp=datetime.now(timezone.utc),
            anomaly_type=anomaly_type,
            severity=severity,
            source_metric=metric_name,
            target_service=service,
            target_namespace=labels.get("namespace", "default"),
            detection_model=detection_model,
            confidence=round(confidence, 4),
            current_value=value,
            expected_range={"min": 0.0, "max": float(np.mean(recent_values) * 2)},
            context={
                "last_10_values": recent_values,
                "isolation_forest_score": round(if_score, 4),
                "lstm_reconstruction_error": round(lstm_error, 4),
                "inference_mode": "legacy",
            },
            prediction=PredictionInfo(
                will_breach_slo=lstm_anomaly,
                estimated_time_to_breach=predicted_time,
            ),
        )

        ANOMALIES_DETECTED.labels(model=detection_model, severity=severity.value).inc()

        # Record in feedback loop (available in both modes)
        if self._feedback_loop is not None:
            self._feedback_loop.record_prediction(
                event_id=event.event_id,
                detection_time=event.timestamp,
                anomaly_type=anomaly_type.value,
                service=service,
                confidence=confidence,
                detection_model=detection_model,
            )

        # Publish to Kafka
        await publish_event(
            producer,
            settings.kafka_topic_anomalies,
            event.model_dump(mode="json"),
            key=f"{anomaly_type.value}:{service}",
        )

        logger.warning(
            "anomaly_detected",
            anomaly_type=anomaly_type.value,
            severity=severity.value,
            service=service,
            metric=metric_name,
            confidence=confidence,
            model=detection_model,
            mode="legacy",
        )

        return event

    # ------------------------------------------------------------------
    # Runtime management
    # ------------------------------------------------------------------

    def enable_enhanced_mode(self) -> bool:
        """Attempt to switch to enhanced mode if ONNX models are loaded."""
        if self._onnx_server and self._onnx_server.is_loaded(ModelType.ISOLATION_FOREST):
            self._enhanced_mode = True
            logger.info("enhanced_mode_enabled")
            return True
        logger.warning("enhanced_mode_unavailable", reason="ONNX IF model not loaded")
        return False

    def disable_enhanced_mode(self) -> None:
        """Switch back to legacy mode."""
        self._enhanced_mode = False
        logger.info("enhanced_mode_disabled")

    def status(self) -> dict[str, Any]:
        """Return comprehensive engine status."""
        status: dict[str, Any] = {
            "mode": "enhanced" if self._enhanced_mode else "legacy",
            "legacy_models": {
                "isolation_forest": {
                    "loaded": self.isolation_forest.model is not None,
                    "version": self.isolation_forest.version,
                },
                "lstm_autoencoder": {
                    "loaded": self.lstm_model.model is not None,
                    "version": self.lstm_model.version,
                },
            },
        }

        if self._onnx_server is not None:
            status["onnx_models"] = self._onnx_server.status()

        if self._ab_router is not None:
            status["ab_test"] = self._ab_router.evaluate()

        if self._feedback_loop is not None:
            status["feedback"] = self._feedback_loop._stats.to_dict()

        if self._drift_monitor is not None:
            recent = self._drift_monitor.recent_drift_events
            status["drift"] = {
                "recent_events": len(recent),
                "metrics_monitored": len(self._drift_monitor._observations),
            }

        return status
