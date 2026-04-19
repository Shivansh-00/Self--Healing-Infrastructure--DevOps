"""Tests for the Drift Monitor."""

from __future__ import annotations

import json
import os
import sys
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import numpy as np
import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.drift_monitor import DriftMonitor, DriftResult


class TestDriftResult:
    def test_creation(self):
        r = DriftResult(
            metric_key="cpu_util",
            timestamp=datetime.now(timezone.utc),
            test_type="ks_and_psi",
            statistic=0.15,
            p_value=0.005,
            is_drifted=True,
            psi_score=0.25,
        )
        assert r.metric_key == "cpu_util"
        assert r.is_drifted is True
        assert r.psi_score == 0.25


class TestDriftMonitor:
    def test_set_baseline(self):
        dm = DriftMonitor()
        values = np.random.randn(1000)
        dm.set_baseline("cpu", values)
        assert "cpu" in dm._baselines
        assert len(dm._baselines["cpu"]) == 1000

    def test_monitored_metrics_empty(self):
        dm = DriftMonitor()
        assert dm.monitored_metrics == []

    def test_monitored_metrics_after_baseline(self):
        dm = DriftMonitor()
        dm.set_baseline("cpu", np.ones(100))
        dm.set_baseline("mem", np.ones(100))
        assert dm.monitored_metrics == ["cpu", "mem"]

    def test_observe_single(self):
        dm = DriftMonitor()
        dm.observe("cpu", 42.0)
        assert len(dm._observations["cpu"]) == 1

    def test_observe_batch(self):
        dm = DriftMonitor()
        dm.observe_batch("cpu", np.array([1.0, 2.0, 3.0]))
        assert len(dm._observations["cpu"]) == 3

    def test_check_returns_none_no_baseline(self):
        dm = DriftMonitor()
        for _ in range(200):
            dm.observe("cpu", np.random.randn())
        result = dm.check("cpu", force=True)
        assert result is None

    def test_check_returns_none_insufficient_observations(self):
        dm = DriftMonitor()
        dm.set_baseline("cpu", np.random.randn(1000))
        # Only 50 observations (need >= 100)
        for _ in range(50):
            dm.observe("cpu", np.random.randn())
        result = dm.check("cpu", force=True)
        assert result is None

    def test_check_no_drift_same_distribution(self):
        """Same distribution should not trigger drift."""
        rng = np.random.default_rng(42)
        dm = DriftMonitor(p_value_threshold=0.01, psi_threshold=0.2)

        baseline = rng.normal(50, 10, 5000)
        dm.set_baseline("cpu", baseline)

        # Observe from the same distribution
        for v in rng.normal(50, 10, 500):
            dm.observe("cpu", float(v))

        result = dm.check("cpu", force=True)
        assert result is not None
        assert result.is_drifted is False
        assert result.p_value > 0.01

    def test_check_detects_drift_shifted_distribution(self):
        """Significantly shifted distribution should trigger drift."""
        rng = np.random.default_rng(42)
        dm = DriftMonitor(p_value_threshold=0.01, psi_threshold=0.2)

        baseline = rng.normal(50, 10, 5000)
        dm.set_baseline("cpu", baseline)

        # Observe from a very different distribution
        for v in rng.normal(200, 5, 500):
            dm.observe("cpu", float(v))

        result = dm.check("cpu", force=True)
        assert result is not None
        assert result.is_drifted is True
        assert result.p_value < 0.01

    def test_check_rate_limiting(self):
        """Second check within interval should return None (not forced)."""
        rng = np.random.default_rng(42)
        dm = DriftMonitor(check_interval_seconds=600)

        dm.set_baseline("cpu", rng.normal(50, 10, 1000))
        for v in rng.normal(50, 10, 200):
            dm.observe("cpu", float(v))

        result1 = dm.check("cpu", force=True)
        assert result1 is not None

        # Second call without force → should be rate-limited
        result2 = dm.check("cpu", force=False)
        assert result2 is None

    def test_check_force_bypasses_rate_limit(self):
        """Force=True should bypass rate limiting."""
        rng = np.random.default_rng(42)
        dm = DriftMonitor(check_interval_seconds=600)

        dm.set_baseline("cpu", rng.normal(50, 10, 1000))
        for v in rng.normal(50, 10, 200):
            dm.observe("cpu", float(v))

        result1 = dm.check("cpu", force=True)
        result2 = dm.check("cpu", force=True)
        assert result1 is not None
        assert result2 is not None

    def test_drift_history_recorded(self):
        rng = np.random.default_rng(42)
        dm = DriftMonitor()
        dm.set_baseline("cpu", rng.normal(50, 10, 1000))
        for v in rng.normal(50, 10, 200):
            dm.observe("cpu", float(v))

        dm.check("cpu", force=True)
        assert len(dm._drift_history) == 1

    def test_recent_drift_events(self):
        rng = np.random.default_rng(42)
        dm = DriftMonitor()
        dm.set_baseline("cpu", rng.normal(50, 10, 1000))
        for v in rng.normal(50, 10, 200):
            dm.observe("cpu", float(v))

        dm.check("cpu", force=True)
        events = dm.recent_drift_events
        assert len(events) == 1
        assert events[0]["metric_key"] == "cpu"
        assert "p_value" in events[0]
        assert "ks_statistic" in events[0]

    def test_retrain_callback_on_drift(self):
        """Callback should be invoked when drift is detected."""
        callback = MagicMock()
        rng = np.random.default_rng(42)
        dm = DriftMonitor(retrain_callback=callback)

        dm.set_baseline("cpu", rng.normal(50, 10, 5000))
        # Very different distribution → drift
        for v in rng.normal(200, 5, 500):
            dm.observe("cpu", float(v))

        dm.check("cpu", force=True)
        callback.assert_called_once()
        assert "drift_detected:cpu" in callback.call_args[0][0]

    def test_retrain_callback_not_called_no_drift(self):
        """Callback should NOT be invoked when no drift."""
        callback = MagicMock()
        rng = np.random.default_rng(42)
        dm = DriftMonitor(retrain_callback=callback)

        dm.set_baseline("cpu", rng.normal(50, 10, 5000))
        for v in rng.normal(50, 10, 500):
            dm.observe("cpu", float(v))

        dm.check("cpu", force=True)
        callback.assert_not_called()

    def test_load_baselines_from_npz(self):
        rng = np.random.default_rng(42)
        dm = DriftMonitor()

        cpu_data = rng.normal(50, 10, 1000)
        mem_data = rng.normal(70, 5, 1000)

        with tempfile.NamedTemporaryFile(suffix=".npz", delete=False) as f:
            path = f.name
            np.savez(path, cpu=cpu_data, mem=mem_data)

        try:
            dm.load_baselines_from_file(path)
            assert "cpu" in dm._baselines
            assert "mem" in dm._baselines
            assert len(dm._baselines["cpu"]) == 1000
        finally:
            os.unlink(path)

    def test_load_baselines_from_json(self):
        dm = DriftMonitor()
        data = {"cpu": [1.0, 2.0, 3.0], "mem": [10.0, 20.0, 30.0]}

        with tempfile.NamedTemporaryFile(
            suffix=".json", delete=False, mode="w"
        ) as f:
            json.dump(data, f)
            path = f.name

        try:
            dm.load_baselines_from_file(path)
            assert "cpu" in dm._baselines
            assert len(dm._baselines["cpu"]) == 3
            assert dm._baselines["cpu"][0] == 1.0
        finally:
            os.unlink(path)

    def test_compute_psi_identical(self):
        """PSI of identical distributions should be near zero."""
        data = np.random.default_rng(42).normal(0, 1, 5000)
        psi = DriftMonitor._compute_psi(data, data)
        assert psi < 0.01

    def test_compute_psi_shifted(self):
        """PSI of shifted distributions should be high."""
        rng = np.random.default_rng(42)
        baseline = rng.normal(0, 1, 5000)
        shifted = rng.normal(5, 1, 5000)
        psi = DriftMonitor._compute_psi(baseline, shifted)
        assert psi > 0.2

    def test_check_all(self):
        rng = np.random.default_rng(42)
        dm = DriftMonitor()

        dm.set_baseline("cpu", rng.normal(50, 10, 1000))
        dm.set_baseline("mem", rng.normal(70, 5, 1000))

        for v in rng.normal(50, 10, 200):
            dm.observe("cpu", float(v))
        for v in rng.normal(70, 5, 200):
            dm.observe("mem", float(v))

        results = dm.check_all()
        assert len(results) == 2

    def test_status_output(self):
        rng = np.random.default_rng(42)
        dm = DriftMonitor()
        dm.set_baseline("cpu", rng.normal(50, 10, 1000))

        status = dm.status()
        assert status["monitored_metrics"] == 1
        assert "cpu" in status["metrics"]
        assert status["metrics"]["cpu"]["baseline_size"] == 1000
