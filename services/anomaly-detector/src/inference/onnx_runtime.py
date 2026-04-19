"""
ONNX Runtime Model Server — High-performance inference with zero-copy model swap.

Serves both Isolation Forest and LSTM Autoencoder models exported to ONNX
format, with thread-safe hot-reload and latency tracking.
"""

from __future__ import annotations

import os
import tempfile
import threading
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Any

import numpy as np
from prometheus_client import Counter, Histogram, Gauge

from shared.logging import get_logger

logger = get_logger(__name__)

# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
ONNX_INFERENCE_LATENCY = Histogram(
    "onnx_inference_seconds",
    "ONNX inference latency in seconds",
    ["model_type"],
    buckets=(0.0005, 0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25),
)
ONNX_INFERENCE_ERRORS = Counter(
    "onnx_inference_errors_total",
    "ONNX inference errors",
    ["model_type", "error_type"],
)
ONNX_MODEL_VERSION = Gauge(
    "onnx_model_version_info",
    "Current loaded model version (encoded as hash)",
    ["model_type"],
)


class ModelType(str, Enum):
    ISOLATION_FOREST = "isolation_forest"
    LSTM_AUTOENCODER = "lstm_autoencoder"


@dataclass(frozen=True)
class InferenceResult:
    """Inference output from an ONNX model."""

    score: float
    is_anomaly: bool
    raw_output: np.ndarray
    model_version: str
    model_type: ModelType


class ONNXModelServer:
    """
    Thread-safe ONNX Runtime model server with hot-reload capability.

    Supports both Isolation Forest (point anomaly) and LSTM Autoencoder
    (temporal anomaly) models. Models are loaded from local paths or S3
    and served via ONNX Runtime InferenceSession for maximum throughput.
    """

    def __init__(self) -> None:
        self._sessions: dict[ModelType, Any] = {}
        self._versions: dict[ModelType, str] = {}
        self._metadata: dict[ModelType, dict[str, Any]] = {}
        self._lock = threading.RLock()

    # ------------------------------------------------------------------
    # Model loading
    # ------------------------------------------------------------------

    def load_model(
        self,
        model_type: ModelType,
        model_path: str | Path,
        version: str = "unknown",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Load an ONNX model from a local file path."""
        import onnxruntime as ort

        model_path = Path(model_path)
        if not model_path.exists():
            raise FileNotFoundError(f"Model file not found: {model_path}")

        # Configure session for optimal CPU inference
        sess_options = ort.SessionOptions()
        sess_options.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_ALL
        sess_options.intra_op_num_threads = int(os.getenv("ONNX_INTRA_THREADS", "2"))
        sess_options.inter_op_num_threads = int(os.getenv("ONNX_INTER_THREADS", "1"))
        sess_options.enable_mem_pattern = True

        session = ort.InferenceSession(
            str(model_path),
            sess_options,
            providers=["CPUExecutionProvider"],
        )

        with self._lock:
            self._sessions[model_type] = session
            self._versions[model_type] = version
            self._metadata[model_type] = metadata or {}

        ONNX_MODEL_VERSION.labels(model_type=model_type.value).set(
            hash(version) % 1_000_000
        )
        logger.info(
            "onnx_model_loaded",
            model_type=model_type.value,
            version=version,
            path=str(model_path),
        )

    def load_from_s3(
        self,
        model_type: ModelType,
        bucket: str,
        key: str,
        version: str = "s3-latest",
    ) -> None:
        """Download model from S3 and load into ONNX Runtime."""
        import boto3

        s3 = boto3.client("s3", region_name=os.getenv("AWS_REGION", "us-east-1"))
        with tempfile.TemporaryDirectory() as tmpdir:
            local_path = os.path.join(tmpdir, f"{model_type.value}.onnx")
            s3.download_file(bucket, key, local_path)

            # Check for metadata sidecar
            meta_key = key.rsplit(".", 1)[0] + "_metadata.json"
            metadata: dict[str, Any] = {}
            try:
                import json

                meta_path = os.path.join(tmpdir, "metadata.json")
                s3.download_file(bucket, meta_key, meta_path)
                metadata = json.loads(Path(meta_path).read_text())
                version = metadata.get("version", version)
            except Exception:
                pass  # Metadata sidecar is optional

            self.load_model(model_type, local_path, version, metadata)

    # ------------------------------------------------------------------
    # Inference
    # ------------------------------------------------------------------

    def predict_isolation_forest(
        self,
        features: np.ndarray,
        threshold: float = 0.7,
    ) -> InferenceResult:
        """
        Run Isolation Forest inference.

        Args:
            features: 1-D feature vector (n_features,)
            threshold: anomaly score threshold (0-1)

        Returns:
            InferenceResult with anomaly score and classification.
        """
        session = self._get_session(ModelType.ISOLATION_FOREST)
        if session is None:
            return self._fallback_result(ModelType.ISOLATION_FOREST)

        with ONNX_INFERENCE_LATENCY.labels(model_type="isolation_forest").time():
            try:
                input_name = session.get_inputs()[0].name
                data = features.reshape(1, -1).astype(np.float32)
                outputs = session.run(None, {input_name: data})

                # ONNX IF outputs: [labels, scores]
                # labels: -1 (anomaly) or 1 (normal)
                # scores: decision function values
                if len(outputs) >= 2:
                    raw_score = float(outputs[1][0][1])  # Anomaly probability
                else:
                    raw_score = float(outputs[0][0])

                # Normalize to 0-1 range
                anomaly_score = max(0.0, min(1.0, raw_score))
                is_anomaly = anomaly_score >= threshold

                return InferenceResult(
                    score=anomaly_score,
                    is_anomaly=is_anomaly,
                    raw_output=np.array(outputs[0]),
                    model_version=self._versions.get(
                        ModelType.ISOLATION_FOREST, "unknown"
                    ),
                    model_type=ModelType.ISOLATION_FOREST,
                )

            except Exception as exc:
                ONNX_INFERENCE_ERRORS.labels(
                    model_type="isolation_forest",
                    error_type=type(exc).__name__,
                ).inc()
                logger.error("if_onnx_inference_error", error=str(exc))
                return self._fallback_result(ModelType.ISOLATION_FOREST)

    def predict_lstm_autoencoder(
        self,
        time_window: np.ndarray,
        threshold: float | None = None,
        mean_error: float = 0.0,
        std_error: float = 1.0,
        sigma: float = 3.0,
    ) -> InferenceResult:
        """
        Run LSTM Autoencoder inference.

        Args:
            time_window: shape (window_size, n_features)
            threshold: explicit threshold (overrides dynamic)
            mean_error: running mean of reconstruction error
            std_error: running std of reconstruction error
            sigma: number of sigmas for dynamic threshold

        Returns:
            InferenceResult with reconstruction error score.
        """
        session = self._get_session(ModelType.LSTM_AUTOENCODER)
        if session is None:
            return self._fallback_result(ModelType.LSTM_AUTOENCODER)

        with ONNX_INFERENCE_LATENCY.labels(model_type="lstm_autoencoder").time():
            try:
                input_name = session.get_inputs()[0].name
                data = time_window.reshape(1, *time_window.shape).astype(np.float32)
                outputs = session.run(None, {input_name: data})

                reconstructed = outputs[0]
                error = float(np.mean(np.abs(data - reconstructed)))

                # Dynamic threshold
                if threshold is None:
                    threshold = mean_error + sigma * std_error

                is_anomaly = error > threshold

                return InferenceResult(
                    score=error,
                    is_anomaly=is_anomaly,
                    raw_output=reconstructed.flatten(),
                    model_version=self._versions.get(
                        ModelType.LSTM_AUTOENCODER, "unknown"
                    ),
                    model_type=ModelType.LSTM_AUTOENCODER,
                )

            except Exception as exc:
                ONNX_INFERENCE_ERRORS.labels(
                    model_type="lstm_autoencoder",
                    error_type=type(exc).__name__,
                ).inc()
                logger.error("lstm_onnx_inference_error", error=str(exc))
                return self._fallback_result(ModelType.LSTM_AUTOENCODER)

    # ------------------------------------------------------------------
    # Model management
    # ------------------------------------------------------------------

    def is_loaded(self, model_type: ModelType) -> bool:
        with self._lock:
            return model_type in self._sessions

    def get_version(self, model_type: ModelType) -> str:
        with self._lock:
            return self._versions.get(model_type, "not-loaded")

    def get_metadata(self, model_type: ModelType) -> dict[str, Any]:
        with self._lock:
            return self._metadata.get(model_type, {})

    def status(self) -> dict[str, Any]:
        """Return status of all loaded models."""
        with self._lock:
            return {
                mt.value: {
                    "loaded": mt in self._sessions,
                    "version": self._versions.get(mt, "not-loaded"),
                }
                for mt in ModelType
            }

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _get_session(self, model_type: ModelType) -> Any | None:
        with self._lock:
            return self._sessions.get(model_type)

    @staticmethod
    def _fallback_result(model_type: ModelType) -> InferenceResult:
        """Return a safe default when model is unavailable."""
        return InferenceResult(
            score=0.0,
            is_anomaly=False,
            raw_output=np.array([]),
            model_version="unavailable",
            model_type=model_type,
        )
