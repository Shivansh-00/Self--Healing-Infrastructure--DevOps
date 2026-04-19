"""Tests for the Anomaly Detector service."""

from __future__ import annotations

import os
import sys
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


class TestIsolationForestModel:
    def test_default_model_bootstrap(self):
        """Model should bootstrap with synthetic data when S3 is unavailable."""
        from src.models import IsolationForestModel

        model = IsolationForestModel()
        model._init_default_model()

        assert model.model is not None
        assert model.version == "default-bootstrap"

    def test_predict_returns_score_and_flag(self):
        """predict() should return (score, is_anomaly) tuple."""
        from src.models import IsolationForestModel

        model = IsolationForestModel()
        model._init_default_model()

        features = np.random.default_rng(0).normal(0, 1, 10)
        score, is_anomaly = model.predict(features)

        assert 0.0 <= score <= 1.0
        assert isinstance(is_anomaly, (bool, np.bool_))

    def test_anomaly_detection_on_outlier(self):
        """Extreme outliers should produce higher anomaly scores."""
        from src.models import IsolationForestModel

        model = IsolationForestModel()
        model._init_default_model()

        normal = np.zeros(10)
        outlier = np.full(10, 100.0)

        normal_score, _ = model.predict(normal)
        outlier_score, _ = model.predict(outlier)

        # Outlier should have a higher anomaly score
        assert outlier_score >= normal_score

    @patch("src.models.boto3")
    def test_load_from_s3_fallback(self, mock_boto3):
        """When S3 fails, model should fall back to default bootstrap."""
        from src.models import IsolationForestModel

        mock_client = MagicMock()
        mock_boto3.client.return_value = mock_client
        mock_client.get_object.side_effect = Exception("S3 not reachable")

        model = IsolationForestModel()
        model.load_from_s3()

        assert model.version == "default-bootstrap"
        assert model.model is not None


class TestLSTMAutoencoderModel:
    def test_init_state(self):
        """Model should initialize with None model and zero stats."""
        from src.models import LSTMAutoencoderModel

        model = LSTMAutoencoderModel()
        assert model.model is None
        assert model.version == "unknown"
        assert model._mean_error == 0.0

    @patch("src.models.boto3")
    def test_load_s3_failure_sets_unavailable(self, mock_boto3):
        """Failed S3 load should set version to 'unavailable'."""
        from src.models import LSTMAutoencoderModel

        mock_client = MagicMock()
        mock_boto3.client.return_value = mock_client
        mock_client.download_file.side_effect = Exception("S3 error")

        model = LSTMAutoencoderModel()
        model.load_from_s3()

        assert model.version == "unavailable"
        assert model.model is None
