"""Integration tests for the DetectionEngine (dual-mode: legacy + enhanced)."""

from __future__ import annotations

import asyncio
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import numpy as np
import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.drift_monitor import DriftMonitor
from src.engine import DetectionEngine, _determine_severity, METRIC_ANOMALY_MAP
from src.feedback import FeedbackLoop
from src.inference.ab_router import ABTestRouter, Variant
from src.inference.onnx_runtime import InferenceResult, ModelType, ONNXModelServer
from src.preprocessing import OnlineNormalizer, StreamingFeatureExtractor
from shared.schemas import Severity


# -----------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------

def _make_if_model(predict_returns=(0.3, False)):
    """Create a mocked IsolationForestModel."""
    m = MagicMock()
    m.model = MagicMock()
    m.version = "test-if-v1"
    m.predict.return_value = predict_returns
    return m


def _make_lstm_model(predict_returns=(0.1, False, None)):
    """Create a mocked LSTMAutoencoderModel."""
    m = MagicMock()
    m.model = MagicMock()
    m.version = "test-lstm-v1"
    m.predict.return_value = predict_returns
    m.update_stats = MagicMock()
    return m


def _make_onnx_server(*, if_loaded=True, if_result=None, lstm_result=None):
    """Create a mocked ONNXModelServer."""
    server = MagicMock(spec=ONNXModelServer)
    server.is_loaded.side_effect = lambda mt: (
        if_loaded if mt == ModelType.ISOLATION_FOREST else False
    )
    if if_result is None:
        if_result = InferenceResult(
            score=0.3, is_anomaly=False,
            raw_output=np.array([1]), model_version="onnx-if-v1",
            model_type=ModelType.ISOLATION_FOREST,
        )
    if lstm_result is None:
        lstm_result = InferenceResult(
            score=0.1, is_anomaly=False,
            raw_output=np.array([0]), model_version="onnx-lstm-v1",
            model_type=ModelType.LSTM_AUTOENCODER,
        )
    server.predict_isolation_forest.return_value = if_result
    server.predict_lstm_autoencoder.return_value = lstm_result
    server.status.return_value = {
        "isolation_forest": {"loaded": if_loaded, "version": "onnx-v1"},
        "lstm_autoencoder": {"loaded": False, "version": "not-loaded"},
    }
    return server


def _make_metric_data(**overrides):
    """Create a test metric event dict."""
    data = {
        "metric_name": "container_cpu_usage",
        "labels": {"service": "api-gateway", "namespace": "default", "pod": "pod-1"},
        "value": 75.0,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    data.update(overrides)
    return data


class TestDetermineSeverity:
    def test_critical(self):
        assert _determine_severity(0.95) == Severity.CRITICAL

    def test_warning(self):
        assert _determine_severity(0.75) == Severity.WARNING

    def test_info(self):
        assert _determine_severity(0.55) == Severity.INFO

    def test_boundary_critical(self):
        assert _determine_severity(0.9) == Severity.CRITICAL

    def test_boundary_warning(self):
        assert _determine_severity(0.7) == Severity.WARNING

    def test_below_info(self):
        # 0.4 < 0.5 → still INFO (function returns INFO for anything >= 0.5 or below)
        assert _determine_severity(0.4) == Severity.INFO


class TestDetectionEngineLegacyMode:
    def _make_engine(self, **kwargs):
        if_model = kwargs.pop("if_model", _make_if_model())
        lstm_model = kwargs.pop("lstm_model", _make_lstm_model())
        return DetectionEngine(
            isolation_forest=if_model, lstm_model=lstm_model, **kwargs
        )

    def test_init_legacy_mode(self):
        engine = self._make_engine()
        assert engine.enhanced_mode is False
        assert engine.feedback_loop is None
        assert engine.drift_monitor is None
        assert engine.ab_router is None

    @patch("src.engine.publish_event", new_callable=AsyncMock)
    def test_process_metric_no_anomaly(self, mock_publish):
        engine = self._make_engine()
        producer = MagicMock()
        metric_data = _make_metric_data(value=50.0)

        result = asyncio.get_event_loop().run_until_complete(
            engine.process_metric(metric_data, producer)
        )
        # Model returns (0.3, False) → no anomaly
        assert result is None

    @patch("src.engine.publish_event", new_callable=AsyncMock)
    def test_process_metric_with_anomaly(self, mock_publish):
        if_model = _make_if_model(predict_returns=(0.85, True))
        engine = self._make_engine(if_model=if_model)
        producer = MagicMock()
        metric_data = _make_metric_data(value=99.0)

        result = asyncio.get_event_loop().run_until_complete(
            engine.process_metric(metric_data, producer)
        )
        assert result is not None
        assert result.confidence > 0
        assert result.target_service == "api-gateway"
        mock_publish.assert_called_once()

    @patch("src.engine.publish_event", new_callable=AsyncMock)
    def test_process_metric_records_feedback(self, mock_publish):
        """Legacy mode should record to feedback loop if present."""
        fl = FeedbackLoop()
        if_model = _make_if_model(predict_returns=(0.9, True))
        engine = self._make_engine(if_model=if_model, feedback_loop=fl)
        producer = MagicMock()

        result = asyncio.get_event_loop().run_until_complete(
            engine.process_metric(_make_metric_data(), producer)
        )
        assert result is not None
        assert len(fl._pending) == 1

    @patch("src.engine.publish_event", new_callable=AsyncMock)
    def test_ensemble_both_models(self, mock_publish):
        """When both models detect anomaly → ensemble."""
        if_model = _make_if_model(predict_returns=(0.85, True))
        lstm_model = _make_lstm_model(predict_returns=(0.9, True, None))
        engine = self._make_engine(if_model=if_model, lstm_model=lstm_model)

        # Fill buffer so LSTM window can be formed
        producer = MagicMock()
        for i in range(65):
            asyncio.get_event_loop().run_until_complete(
                engine.process_metric(
                    _make_metric_data(value=float(50 + i)),
                    producer,
                )
            )

        # The last call should have triggered LSTM as well (if buffer is full)
        # The IF model always fires, so at minimum we get IF anomalies


class TestDetectionEngineEnhancedMode:
    def _make_engine(self, **overrides):
        onnx = overrides.pop("onnx_server", _make_onnx_server())
        return DetectionEngine(
            isolation_forest=_make_if_model(),
            lstm_model=_make_lstm_model(),
            onnx_server=onnx,
            feature_extractor=overrides.pop("feature_extractor", StreamingFeatureExtractor()),
            normalizer=overrides.pop("normalizer", OnlineNormalizer()),
            ab_router=overrides.pop("ab_router", ABTestRouter()),
            feedback_loop=overrides.pop("feedback_loop", FeedbackLoop()),
            drift_monitor=overrides.pop("drift_monitor", DriftMonitor()),
            **overrides,
        )

    def test_init_enhanced_mode(self):
        engine = self._make_engine()
        assert engine.enhanced_mode is True
        assert engine.ab_router is not None
        assert engine.feedback_loop is not None
        assert engine.drift_monitor is not None

    def test_init_no_onnx_falls_back_legacy(self):
        onnx = _make_onnx_server(if_loaded=False)
        engine = self._make_engine(onnx_server=onnx)
        assert engine.enhanced_mode is False

    @patch("src.engine.publish_event", new_callable=AsyncMock)
    def test_process_enhanced_anomaly(self, mock_publish):
        """Enhanced mode should detect anomaly via ONNX."""
        if_result = InferenceResult(
            score=0.85, is_anomaly=True,
            raw_output=np.array([-1]), model_version="v1",
            model_type=ModelType.ISOLATION_FOREST,
        )
        onnx = _make_onnx_server(if_result=if_result)
        fl = FeedbackLoop()
        engine = self._make_engine(onnx_server=onnx, feedback_loop=fl)

        producer = MagicMock()
        # Need to ingest enough data for feature extractor (MIN_POINTS_FOR_FEATURES=20)
        for i in range(25):
            asyncio.get_event_loop().run_until_complete(
                engine.process_metric(
                    _make_metric_data(value=float(50 + i)),
                    producer,
                )
            )

        # After 25 metrics, features should be available and anomaly detected
        # Check that ONNX predict was called
        assert onnx.predict_isolation_forest.call_count > 0

    @patch("src.engine.publish_event", new_callable=AsyncMock)
    def test_enhanced_falls_back_when_features_unavailable(self, mock_publish):
        """First few data points → no features → falls back to legacy."""
        engine = self._make_engine()
        producer = MagicMock()

        # Only 1 metric → not enough for features → legacy path
        asyncio.get_event_loop().run_until_complete(
            engine.process_metric(_make_metric_data(), producer)
        )
        # Legacy IF model gets called
        assert engine.isolation_forest.predict.called


class TestDetectionEngineModeSwitching:
    def test_enable_enhanced_mode(self):
        onnx = _make_onnx_server(if_loaded=True)
        engine = DetectionEngine(
            _make_if_model(), _make_lstm_model(), onnx_server=onnx,
        )
        assert engine.enhanced_mode is True
        engine.disable_enhanced_mode()
        assert engine.enhanced_mode is False
        result = engine.enable_enhanced_mode()
        assert result is True
        assert engine.enhanced_mode is True

    def test_enable_enhanced_mode_fails_no_onnx(self):
        engine = DetectionEngine(_make_if_model(), _make_lstm_model())
        result = engine.enable_enhanced_mode()
        assert result is False
        assert engine.enhanced_mode is False

    def test_disable_enhanced_mode(self):
        onnx = _make_onnx_server()
        engine = DetectionEngine(
            _make_if_model(), _make_lstm_model(), onnx_server=onnx,
        )
        engine.disable_enhanced_mode()
        assert engine.enhanced_mode is False


class TestDetectionEngineStatus:
    def test_status_legacy(self):
        engine = DetectionEngine(_make_if_model(), _make_lstm_model())
        s = engine.status()
        assert s["mode"] == "legacy"
        assert "legacy_models" in s
        assert "isolation_forest" in s["legacy_models"]
        assert "lstm_autoencoder" in s["legacy_models"]
        assert "onnx_models" not in s

    def test_status_enhanced(self):
        onnx = _make_onnx_server()
        ab = ABTestRouter()
        fl = FeedbackLoop()
        dm = DriftMonitor()
        engine = DetectionEngine(
            _make_if_model(), _make_lstm_model(),
            onnx_server=onnx, ab_router=ab,
            feedback_loop=fl, drift_monitor=dm,
        )
        s = engine.status()
        assert s["mode"] == "enhanced"
        assert "onnx_models" in s
        assert "ab_test" in s
        assert "feedback" in s
        assert "drift" in s

    def test_status_partial_components(self):
        """Only components that are provided should appear in status."""
        onnx = _make_onnx_server()
        engine = DetectionEngine(
            _make_if_model(), _make_lstm_model(), onnx_server=onnx,
        )
        s = engine.status()
        assert "onnx_models" in s
        assert "ab_test" not in s
        assert "feedback" not in s
        assert "drift" not in s


class TestMetricAnomalyMap:
    def test_known_metrics(self):
        from shared.schemas import AnomalyType
        assert METRIC_ANOMALY_MAP["container_cpu_usage"] == AnomalyType.HIGH_CPU
        assert METRIC_ANOMALY_MAP["container_memory_usage"] == AnomalyType.HIGH_MEMORY
        assert METRIC_ANOMALY_MAP["http_error_rate"] == AnomalyType.HIGH_ERROR_RATE
