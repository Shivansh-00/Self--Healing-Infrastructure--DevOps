"""Tests for the OnlineNormalizer."""

from __future__ import annotations

import json
import os
import sys
import tempfile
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

from src.preprocessing.normalizer import OnlineNormalizer, _WelfordState


class TestWelfordState:
    def test_single_update(self):
        ws = _WelfordState()
        ws.update(5.0)
        assert ws.count == 1
        assert ws.mean == 5.0

    def test_multiple_updates(self):
        ws = _WelfordState()
        values = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
        for v in values:
            ws.update(v)

        assert ws.count == 8
        assert abs(ws.mean - np.mean(values)) < 1e-10
        assert abs(ws.variance - np.var(values, ddof=1)) < 1e-10

    def test_std(self):
        ws = _WelfordState()
        for v in [1.0, 2.0, 3.0, 4.0, 5.0]:
            ws.update(v)
        assert abs(ws.std - np.std([1, 2, 3, 4, 5], ddof=1)) < 1e-10

    def test_variance_single_sample(self):
        ws = _WelfordState()
        ws.update(10.0)
        assert ws.variance == 1.0  # Sentinel for single-sample

    def test_serialization_roundtrip(self):
        ws = _WelfordState()
        for v in [1.0, 3.0, 5.0, 7.0]:
            ws.update(v)
        d = ws.to_dict()
        ws2 = _WelfordState.from_dict(d)
        assert ws2.count == ws.count
        assert abs(ws2.mean - ws.mean) < 1e-12
        assert abs(ws2.m2 - ws.m2) < 1e-12


class TestOnlineNormalizer:
    def test_partial_fit_accumulates(self):
        norm = OnlineNormalizer()
        norm.partial_fit({"a": 1.0, "b": 2.0})
        norm.partial_fit({"a": 3.0, "b": 4.0})
        assert norm._states["a"].count == 2
        assert norm._states["b"].count == 2

    def test_transform_passthrough_with_few_samples(self):
        """With < 10 samples, transform should pass values through."""
        norm = OnlineNormalizer()
        for _ in range(5):
            norm.partial_fit({"x": 10.0})
        result = norm.transform({"x": 10.0})
        assert result["x"] == 10.0

    def test_transform_z_scores(self):
        """With enough samples, transform should produce z-scores."""
        norm = OnlineNormalizer()
        rng = np.random.default_rng(42)
        values = rng.normal(100, 15, 200)
        for v in values:
            norm.partial_fit({"temp": float(v)})

        # The mean value should normalize near zero
        result = norm.transform({"temp": 100.0})
        assert abs(result["temp"]) < 0.5

        # A value 2 SDs above should normalize near 2
        result_high = norm.transform({"temp": 130.0})
        assert result_high["temp"] > 1.0

    def test_transform_clips_extreme(self):
        """Values far from mean should be clipped to clip_value."""
        norm = OnlineNormalizer(clip_value=5.0)
        for i in range(100):
            norm.partial_fit({"x": float(i % 10)})

        # Extremely large value should be clipped
        result = norm.transform({"x": 999999.0})
        assert result["x"] <= 5.0

    def test_transform_constant_feature(self):
        """Constant features (std=0) should normalize to 0."""
        norm = OnlineNormalizer()
        for _ in range(20):
            norm.partial_fit({"const": 42.0})
        result = norm.transform({"const": 42.0})
        assert result["const"] == 0.0

    def test_fit_transform(self):
        """fit_transform should update stats and return normalized values."""
        norm = OnlineNormalizer()
        for _ in range(20):
            norm.partial_fit({"a": 10.0})
        result = norm.fit_transform({"a": 10.0})
        assert "a" in result
        assert norm._states["a"].count == 21  # 20 + 1

    def test_unknown_feature_passthrough(self):
        """Features not yet in states should pass through."""
        norm = OnlineNormalizer()
        result = norm.transform({"never_seen": 42.0})
        assert result["never_seen"] == 42.0

    def test_persistence_save_load(self):
        """Normalizer should save/load stats from JSON."""
        norm = OnlineNormalizer()
        rng = np.random.default_rng(7)
        for v in rng.normal(50, 10, 100):
            norm.partial_fit({"f1": float(v), "f2": float(v * 2)})

        with tempfile.NamedTemporaryFile(suffix=".json", delete=False, mode="w") as f:
            path = f.name
            norm.save(path)

        try:
            norm2 = OnlineNormalizer()
            norm2.load(path)
            assert norm2._states["f1"].count == 100
            assert abs(norm2._states["f1"].mean - norm._states["f1"].mean) < 1e-10
        finally:
            os.unlink(path)

    def test_multiple_features_independent(self):
        """Each feature should have independent statistics."""
        norm = OnlineNormalizer()
        for i in range(50):
            norm.partial_fit({"low": float(i), "high": float(i * 1000)})

        # low has mean ~24.5, high has mean ~24500
        assert abs(norm._states["low"].mean - 24.5) < 1.0
        assert abs(norm._states["high"].mean - 24500.0) < 100.0
