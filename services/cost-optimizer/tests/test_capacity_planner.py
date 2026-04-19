"""Tests for the capacity planner."""

from __future__ import annotations

import pytest

from src.capacity_planner import CapacityPlanner, DataPoint


@pytest.fixture
def planner():
    return CapacityPlanner()


class TestLinearRegression:
    def test_constant_series(self):
        # All points at y=5 → slope=0
        series = [DataPoint(timestamp=i * 3600, value=5.0) for i in range(10)]
        slope, intercept, r2 = CapacityPlanner._linear_regression(series)
        assert abs(slope) < 1e-10
        assert abs(intercept - 5.0) < 1e-10

    def test_linear_growth(self):
        # y = 2*t + 1 (t in hours)
        series = [DataPoint(timestamp=i * 3600, value=2 * i + 1) for i in range(10)]
        slope, intercept, r2 = CapacityPlanner._linear_regression(series)
        # Slope should be 2/3600 per-second
        assert abs(slope - 2.0 / 3600) < 1e-8
        assert abs(r2 - 1.0) < 1e-6

    def test_single_point(self):
        series = [DataPoint(timestamp=1000, value=42.0)]
        slope, intercept, r2 = CapacityPlanner._linear_regression(series)
        assert slope == 0.0
        assert intercept == 42.0
        assert r2 == 0.0

    def test_two_points(self):
        series = [
            DataPoint(timestamp=0, value=10.0),
            DataPoint(timestamp=100, value=20.0),
        ]
        slope, intercept, r2 = CapacityPlanner._linear_regression(series)
        assert abs(slope - 0.1) < 1e-10  # 10 / 100
        assert abs(r2 - 1.0) < 1e-6

    def test_empty_series(self):
        slope, intercept, r2 = CapacityPlanner._linear_regression([])
        assert slope == 0.0
        assert intercept == 0.0
        assert r2 == 0.0


class TestRecommendations:
    def test_critical_runway(self, planner):
        rec = planner._make_recommendation(90.0, 3.0, 5.0, "cpu")
        assert "CRITICAL" in rec

    def test_warning_runway(self, planner):
        rec = planner._make_recommendation(70.0, 20.0, 2.0, "memory")
        assert "WARNING" in rec

    def test_watch_high_util(self, planner):
        rec = planner._make_recommendation(80.0, 100.0, 0.5, "storage")
        assert "WATCH" in rec

    def test_stable_no_growth(self, planner):
        rec = planner._make_recommendation(40.0, 9999.0, -0.1, "cpu")
        assert "STABLE" in rec

    def test_healthy(self, planner):
        rec = planner._make_recommendation(50.0, 200.0, 0.5, "cpu")
        assert "HEALTHY" in rec


class TestBuildSummary:
    def test_mixed_forecasts(self, planner):
        from src.capacity_planner import CapacityForecast

        forecasts = [
            CapacityForecast(
                resource="cpu", scope="cluster",
                current_utilization_pct=90, capacity_limit=100,
                growth_rate_per_day=5, runway_days=5, confidence=0.9,
            ),
            CapacityForecast(
                resource="memory", scope="cluster",
                current_utilization_pct=60, capacity_limit=100,
                growth_rate_per_day=1, runway_days=40, confidence=0.8,
            ),
            CapacityForecast(
                resource="storage", scope="cluster",
                current_utilization_pct=30, capacity_limit=100,
                growth_rate_per_day=0.1, runway_days=700, confidence=0.7,
            ),
        ]
        summary = planner._build_summary(forecasts)
        assert "CRITICAL" in summary
        assert "WARNING" in summary
        assert "HEALTHY" in summary
