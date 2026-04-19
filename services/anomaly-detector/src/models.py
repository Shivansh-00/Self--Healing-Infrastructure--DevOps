"""Model management — load, reload, and serve ML models."""

from __future__ import annotations

import io
import os
import tempfile
from typing import Any

import boto3
import joblib
import numpy as np

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)


class IsolationForestModel:
    """Wrapper around the scikit-learn Isolation Forest model."""

    def __init__(self):
        self.model = None
        self.version: str = "unknown"

    def load_from_s3(self) -> None:
        """Download and load the Isolation Forest model from S3."""
        s3 = boto3.client("s3", region_name=settings.aws_region)
        try:
            response = s3.get_object(
                Bucket=settings.model_s3_bucket,
                Key=settings.isolation_forest_key,
            )
            model_bytes = response["Body"].read()
            self.model = joblib.load(io.BytesIO(model_bytes))
            self.version = response.get("VersionId", "latest")
            logger.info(
                "isolation_forest_loaded",
                version=self.version,
                size_bytes=len(model_bytes),
            )
        except Exception as exc:
            logger.error("isolation_forest_load_failed", error=str(exc))
            self._init_default_model()

    def _init_default_model(self) -> None:
        """Initialize a default Isolation Forest model for bootstrap."""
        from sklearn.ensemble import IsolationForest

        self.model = IsolationForest(
            n_estimators=100,
            contamination=0.1,
            random_state=42,
        )
        # Fit on synthetic normal data for bootstrapping
        normal_data = np.random.default_rng(42).normal(0, 1, (1000, 10))
        self.model.fit(normal_data)
        self.version = "default-bootstrap"
        logger.warning("using_default_isolation_forest")

    def predict(self, features: np.ndarray) -> tuple[float, bool]:
        """
        Run inference on a single data point.

        Returns:
            (anomaly_score, is_anomaly)
            Score is normalized to 0.0..1.0; True if above threshold.
        """
        if self.model is None:
            self._init_default_model()

        # sklearn returns -1 for anomalies, 1 for normal
        raw_score = self.model.decision_function(features.reshape(1, -1))[0]
        # Normalize: lower raw_score = more anomalous; map to 0-1
        anomaly_score = max(0.0, min(1.0, 0.5 - raw_score))
        is_anomaly = anomaly_score >= settings.isolation_forest_threshold
        return anomaly_score, is_anomaly


class LSTMAutoencoderModel:
    """Wrapper for the LSTM Autoencoder model (TensorFlow/Keras)."""

    def __init__(self):
        self.model = None
        self.version: str = "unknown"
        self._mean_error: float = 0.0
        self._std_error: float = 1.0

    def load_from_s3(self) -> None:
        """Download and load the LSTM model from S3."""
        s3 = boto3.client("s3", region_name=settings.aws_region)
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                model_path = os.path.join(tmpdir, "model.keras")
                s3.download_file(
                    settings.model_s3_bucket,
                    settings.lstm_model_key,
                    model_path,
                )
                # Lazy import — TensorFlow is heavy
                import tensorflow as tf

                self.model = tf.keras.models.load_model(model_path)
                self.version = "s3-latest"
                logger.info("lstm_autoencoder_loaded", version=self.version)
        except Exception as exc:
            logger.warning("lstm_load_failed_using_fallback", error=str(exc))
            self.model = None
            self.version = "unavailable"

    def predict(
        self, time_window: np.ndarray
    ) -> tuple[float, bool, str | None]:
        """
        Run inference on a time-series window.

        Args:
            time_window: shape (window_size, features)

        Returns:
            (reconstruction_error, is_anomaly, predicted_breach_time)
        """
        if self.model is None:
            return 0.0, False, None

        try:
            # Reshape for LSTM: (1, timesteps, features)
            input_data = time_window.reshape(1, *time_window.shape)
            reconstructed = self.model.predict(input_data, verbose=0)
            error = np.mean(np.abs(input_data - reconstructed))

            # Dynamic threshold
            threshold = self._mean_error + settings.lstm_reconstruction_sigma * self._std_error
            is_anomaly = error > threshold

            predicted_time = None
            if is_anomaly:
                # Estimate time to breach based on error growth rate
                predicted_time = "PT15M"  # Simplified — real impl uses linear extrapolation

            return float(error), is_anomaly, predicted_time
        except Exception as exc:
            logger.error("lstm_prediction_error", error=str(exc))
            return 0.0, False, None

    def update_stats(self, error: float) -> None:
        """Update running mean/std of reconstruction error for dynamic threshold."""
        # Exponential moving average
        alpha = 0.01
        self._mean_error = alpha * error + (1 - alpha) * self._mean_error
        self._std_error = alpha * abs(error - self._mean_error) + (1 - alpha) * self._std_error
