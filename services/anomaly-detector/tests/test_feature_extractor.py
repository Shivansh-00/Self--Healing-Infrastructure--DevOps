"""Tests for the StreamingFeatureExtractor."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.preprocessing.feature_extractor import (
    MIN_POINTS_FOR_FEATURES,
    MetricPoint,
    StreamingFeatureExtractor,
    _RingBuffer,
)


class TestRingBuffer:
    def test_append_and_values(self):
        buf = _RingBuffer(maxlen=5)
        now = datetime.now(timezone.utc)
        for i in range(3):
            buf.append(MetricPoint(timestamp=now + timedelta(seconds=i), value=float(i)))

        assert len(buf) == 3
        np.testing.assert_array_equal(buf.values, [0.0, 1.0, 2.0])

    def test_eviction_at_capacity(self):
        buf = _RingBuffer(maxlen=3)
        now = datetime.now(timezone.utc)
        for i in range(5):
            buf.append(MetricPoint(timestamp=now + timedelta(seconds=i), value=float(i)))

        assert len(buf) == 3
        np.testing.assert_array_equal(buf.values, [2.0, 3.0, 4.0])

    def test_timestamps(self):
        buf = _RingBuffer(maxlen=10)
        now = datetime.now(timezone.utc)
        buf.append(MetricPoint(timestamp=now, value=1.0))
        buf.append(MetricPoint(timestamp=now + timedelta(seconds=1), value=2.0))

        ts = buf.timestamps
        assert len(ts) == 2
        assert ts[0] == now


class TestStreamingFeatureExtractor:
    @pytest.fixture()
    def extractor(self):
        return StreamingFeatureExtractor(buffer_size=300)

    def _ingest_sine_wave(self, ext: StreamingFeatureExtractor, key: str, n: int):
        """Ingest n points of a sine wave for testing."""
        base = datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
        for i in range(n):
            ts = base + timedelta(seconds=i)
            val = 50 + 10 * np.sin(2 * np.pi * i / 60)
            ext.ingest(key, ts, float(val))

    def test_insufficient_data_returns_none(self, extractor):
        """compute_features should return None when buffer < MIN_POINTS."""
        extractor.ingest("cpu:svc1", datetime.now(timezone.utc), 50.0)
        assert extractor.compute_features("cpu:svc1") is None

    def test_sufficient_data_returns_features(self, extractor):
        """After MIN_POINTS ingestions, features should be computed."""
        self._ingest_sine_wave(extractor, "cpu:svc1", MIN_POINTS_FOR_FEATURES + 10)
        features = extractor.compute_features("cpu:svc1")

        assert features is not None
        assert isinstance(features, dict)
        assert len(features) > 0
        # Should have rolling stats for each window
        assert any("mean" in k for k in features)
        assert any("std" in k for k in features)

    def test_rolling_stats_keys(self, extractor):
        """Feature dict should contain mean/std/min/max for each window."""
        self._ingest_sine_wave(extractor, "m:s", 250)
        features = extractor.compute_features("m:s")
        assert features is not None

        for w in (20, 60, 240):
            assert f"rolling_mean_{w}" in features
            assert f"rolling_std_{w}" in features

    def test_frequency_features(self, extractor):
        """Feature dict should contain FFT-derived frequency features."""
        self._ingest_sine_wave(extractor, "m:s", 250)
        features = extractor.compute_features("m:s")
        assert features is not None
        assert any("fft" in k or "freq" in k or "spectral" in k for k in features)

    def test_temporal_features(self, extractor):
        """Feature dict should contain temporal encoding features."""
        self._ingest_sine_wave(extractor, "m:s", 250)
        features = extractor.compute_features("m:s")
        assert features is not None
        assert any("hour" in k or "day" in k for k in features)

    def test_rate_of_change_features(self, extractor):
        """Feature dict should include rate of change metrics."""
        self._ingest_sine_wave(extractor, "m:s", 250)
        features = extractor.compute_features("m:s")
        assert features is not None
        assert any("rate" in k or "change" in k or "diff" in k for k in features)

    def test_lstm_window_returns_none_when_insufficient(self, extractor):
        """compute_lstm_window should return None with insufficient data."""
        self._ingest_sine_wave(extractor, "m:s", 10)
        assert extractor.compute_lstm_window("m:s", window_size=60) is None

    def test_lstm_window_shape(self, extractor):
        """LSTM window should be (window_size, n_features)."""
        self._ingest_sine_wave(extractor, "m:s", 350)
        window = extractor.compute_lstm_window("m:s", window_size=60)
        assert window is not None
        assert window.ndim == 2
        assert window.shape[0] == 60
        assert window.shape[1] > 0

    def test_cross_metric_features_no_pair(self, extractor):
        """Cross-metric features should be empty for unrelated metrics."""
        self._ingest_sine_wave(extractor, "some_weird_metric:svc1", 250)
        cross = extractor.get_cross_metric_features("svc1", "some_weird_metric")
        assert cross == {}

    def test_cross_metric_features_with_pair(self, extractor):
        """Cross-metric features should appear for configured metric pairs."""
        base = datetime(2024, 6, 15, 12, 0, 0, tzinfo=timezone.utc)
        for i in range(100):
            ts = base + timedelta(seconds=i)
            extractor.ingest(f"cpu_usage:svc1", ts, float(50 + i % 10))
            extractor.ingest(f"request_latency_p99:svc1", ts, float(100 + i % 20))

        cross = extractor.get_cross_metric_features("svc1", "cpu_usage")
        assert len(cross) > 0
        assert any("corr" in k for k in cross)

    def test_buffer_length(self, extractor):
        """buffer_length should reflect the number of ingested points."""
        assert extractor.buffer_length("nonexistent") == 0
        self._ingest_sine_wave(extractor, "m:s", 42)
        assert extractor.buffer_length("m:s") == 42

    def test_all_features_are_finite(self, extractor):
        """All computed features should be finite numbers."""
        self._ingest_sine_wave(extractor, "m:s", 250)
        features = extractor.compute_features("m:s")
        assert features is not None
        for name, val in features.items():
            assert np.isfinite(val), f"Feature {name} is not finite: {val}"
