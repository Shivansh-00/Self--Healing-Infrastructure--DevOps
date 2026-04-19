"""Tests for the ONNX Runtime Model Server."""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.inference.onnx_runtime import (
    InferenceResult,
    ModelType,
    ONNXModelServer,
)


class TestInferenceResult:
    def test_frozen_dataclass(self):
        r = InferenceResult(
            score=0.85,
            is_anomaly=True,
            raw_output=np.array([1, 2]),
            model_version="v1",
            model_type=ModelType.ISOLATION_FOREST,
        )
        assert r.score == 0.85
        assert r.is_anomaly is True
        assert r.model_version == "v1"
        assert r.model_type == ModelType.ISOLATION_FOREST


class TestModelType:
    def test_enum_values(self):
        assert ModelType.ISOLATION_FOREST.value == "isolation_forest"
        assert ModelType.LSTM_AUTOENCODER.value == "lstm_autoencoder"


class TestONNXModelServer:
    def test_not_loaded_by_default(self):
        server = ONNXModelServer()
        assert server.is_loaded(ModelType.ISOLATION_FOREST) is False
        assert server.is_loaded(ModelType.LSTM_AUTOENCODER) is False

    def test_get_version_not_loaded(self):
        server = ONNXModelServer()
        assert server.get_version(ModelType.ISOLATION_FOREST) == "not-loaded"

    def test_status_empty(self):
        server = ONNXModelServer()
        s = server.status()
        assert s["isolation_forest"]["loaded"] is False
        assert s["lstm_autoencoder"]["loaded"] is False

    def test_fallback_result_isolation_forest(self):
        r = ONNXModelServer._fallback_result(ModelType.ISOLATION_FOREST)
        assert r.score == 0.0
        assert r.is_anomaly is False
        assert r.model_version == "unavailable"
        assert r.model_type == ModelType.ISOLATION_FOREST

    def test_fallback_result_lstm(self):
        r = ONNXModelServer._fallback_result(ModelType.LSTM_AUTOENCODER)
        assert r.model_type == ModelType.LSTM_AUTOENCODER

    def test_predict_if_no_model_returns_fallback(self):
        server = ONNXModelServer()
        features = np.random.randn(10).astype(np.float32)
        result = server.predict_isolation_forest(features)
        assert result.is_anomaly is False
        assert result.model_version == "unavailable"

    def test_predict_lstm_no_model_returns_fallback(self):
        server = ONNXModelServer()
        window = np.random.randn(60, 1).astype(np.float32)
        result = server.predict_lstm_autoencoder(window)
        assert result.is_anomaly is False
        assert result.model_version == "unavailable"

    def test_load_model_file_not_found(self):
        server = ONNXModelServer()
        with pytest.raises(FileNotFoundError):
            server.load_model(
                ModelType.ISOLATION_FOREST,
                "/nonexistent/model.onnx",
                version="v1",
            )

    @patch("src.inference.onnx_runtime.ort", create=True)
    def test_load_model_mocked(self, mock_ort):
        """Test load_model with mocked onnxruntime."""
        mock_session = MagicMock()
        mock_ort_module = MagicMock()
        mock_ort_module.InferenceSession.return_value = mock_session
        mock_ort_module.SessionOptions.return_value = MagicMock()
        mock_ort_module.GraphOptimizationLevel.ORT_ENABLE_ALL = 99

        server = ONNXModelServer()

        with tempfile.NamedTemporaryFile(suffix=".onnx", delete=False) as f:
            f.write(b"fake-onnx-model-data")
            tmp_path = f.name

        try:
            with patch.dict("sys.modules", {"onnxruntime": mock_ort_module}):
                server.load_model(
                    ModelType.ISOLATION_FOREST, tmp_path, version="v2"
                )
            assert server.is_loaded(ModelType.ISOLATION_FOREST)
            assert server.get_version(ModelType.ISOLATION_FOREST) == "v2"
        finally:
            os.unlink(tmp_path)

    def test_predict_if_with_mock_session(self):
        """Test predict_isolation_forest with a manually injected mock session."""
        server = ONNXModelServer()

        mock_session = MagicMock()
        mock_session.get_inputs.return_value = [MagicMock(name="input")]
        mock_session.get_inputs.return_value[0].name = "input"
        # Simulate ONNX IF output: [labels, scores]
        mock_session.run.return_value = [
            np.array([[-1]]),  # labels
            np.array([[0.2, 0.85]]),  # scores (normal prob, anomaly prob)
        ]

        # Inject mock session directly
        server._sessions[ModelType.ISOLATION_FOREST] = mock_session
        server._versions[ModelType.ISOLATION_FOREST] = "mock-v1"

        features = np.random.randn(15).astype(np.float32)
        result = server.predict_isolation_forest(features, threshold=0.7)

        assert result.is_anomaly is True  # 0.85 >= 0.7
        assert abs(result.score - 0.85) < 1e-5
        assert result.model_version == "mock-v1"
        assert result.model_type == ModelType.ISOLATION_FOREST

    def test_predict_if_below_threshold(self):
        """Score below threshold → not anomaly."""
        server = ONNXModelServer()
        mock_session = MagicMock()
        mock_session.get_inputs.return_value = [MagicMock(name="input")]
        mock_session.get_inputs.return_value[0].name = "input"
        mock_session.run.return_value = [
            np.array([[1]]),
            np.array([[0.7, 0.3]]),  # anomaly prob = 0.3
        ]
        server._sessions[ModelType.ISOLATION_FOREST] = mock_session
        server._versions[ModelType.ISOLATION_FOREST] = "v1"

        result = server.predict_isolation_forest(np.ones(10), threshold=0.7)
        assert result.is_anomaly is False
        assert result.score < 0.7

    def test_predict_lstm_with_mock_session(self):
        """Test LSTM autoencoder prediction with mock session."""
        server = ONNXModelServer()
        mock_session = MagicMock()
        mock_session.get_inputs.return_value = [MagicMock(name="input")]
        mock_session.get_inputs.return_value[0].name = "input"

        window = np.random.randn(60, 1).astype(np.float32)
        # Return reconstruction close to input → low error
        mock_session.run.return_value = [window.reshape(1, 60, 1)]

        server._sessions[ModelType.LSTM_AUTOENCODER] = mock_session
        server._versions[ModelType.LSTM_AUTOENCODER] = "lstm-v1"

        result = server.predict_lstm_autoencoder(window, sigma=3.0)
        assert result.score < 0.5  # Very low reconstruction error
        assert result.is_anomaly is False
        assert result.model_type == ModelType.LSTM_AUTOENCODER

    def test_predict_lstm_high_error_anomaly(self):
        """High reconstruction error → anomaly."""
        server = ONNXModelServer()
        mock_session = MagicMock()
        mock_session.get_inputs.return_value = [MagicMock(name="input")]
        mock_session.get_inputs.return_value[0].name = "input"

        window = np.ones((60, 1), dtype=np.float32)
        # Return very different reconstruction → high error
        mock_session.run.return_value = [np.zeros((1, 60, 1), dtype=np.float32)]

        server._sessions[ModelType.LSTM_AUTOENCODER] = mock_session
        server._versions[ModelType.LSTM_AUTOENCODER] = "v1"

        result = server.predict_lstm_autoencoder(
            window, threshold=0.5  # Explicit low threshold
        )
        assert result.score > 0.5
        assert result.is_anomaly is True

    def test_predict_if_exception_returns_fallback(self):
        """If session.run raises, return fallback."""
        server = ONNXModelServer()
        mock_session = MagicMock()
        mock_session.get_inputs.return_value = [MagicMock(name="input")]
        mock_session.get_inputs.return_value[0].name = "input"
        mock_session.run.side_effect = RuntimeError("ONNX error")

        server._sessions[ModelType.ISOLATION_FOREST] = mock_session
        server._versions[ModelType.ISOLATION_FOREST] = "v1"

        result = server.predict_isolation_forest(np.ones(10))
        assert result.is_anomaly is False
        assert result.model_version == "unavailable"

    def test_predict_lstm_exception_returns_fallback(self):
        """If session.run raises, return fallback."""
        server = ONNXModelServer()
        mock_session = MagicMock()
        mock_session.get_inputs.return_value = [MagicMock(name="input")]
        mock_session.get_inputs.return_value[0].name = "input"
        mock_session.run.side_effect = RuntimeError("ONNX error")

        server._sessions[ModelType.LSTM_AUTOENCODER] = mock_session
        server._versions[ModelType.LSTM_AUTOENCODER] = "v1"

        result = server.predict_lstm_autoencoder(np.ones((60, 1)))
        assert result.is_anomaly is False
        assert result.model_version == "unavailable"

    def test_get_metadata(self):
        server = ONNXModelServer()
        assert server.get_metadata(ModelType.ISOLATION_FOREST) == {}

        # Inject metadata directly
        server._metadata[ModelType.ISOLATION_FOREST] = {"trained_at": "2024-01-01"}
        assert server.get_metadata(ModelType.ISOLATION_FOREST)["trained_at"] == "2024-01-01"

    @patch("boto3.client")
    def test_load_from_s3_mocked(self, mock_boto):
        """Test S3 loading with fully mocked dependencies."""
        mock_s3 = MagicMock()
        mock_boto.return_value = mock_s3

        server = ONNXModelServer()

        # Mock download_file to create a temp file
        def fake_download(bucket, key, local):
            Path(local).write_bytes(b"fake-model")

        mock_s3.download_file.side_effect = fake_download

        with patch.object(server, "load_model") as mock_load:
            server.load_from_s3(
                ModelType.ISOLATION_FOREST,
                bucket="test-bucket",
                key="models/if/model.onnx",
                version="s3-v1",
            )
            mock_load.assert_called_once()
            call_args = mock_load.call_args
            assert call_args[0][0] == ModelType.ISOLATION_FOREST
            assert call_args[0][2] == "s3-v1"
