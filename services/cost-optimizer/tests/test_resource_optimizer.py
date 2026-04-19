"""Tests for the resource optimizer."""

from __future__ import annotations

import pytest

from src.resource_optimizer import (
    ActionType,
    Recommendation,
    ResourceOptimizer,
    ResourceType,
    ResourceUsage,
)


@pytest.fixture
def optimizer():
    return ResourceOptimizer()


class TestResourceUsage:
    def test_utilization_pct(self):
        u = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=1000, actual_avg=300, actual_p95=500, unit="m",
        )
        assert u.utilization_pct == 30.0

    def test_utilization_pct_zero_request(self):
        u = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=0, actual_avg=100, actual_p95=200, unit="m",
        )
        assert u.utilization_pct == 0.0


class TestResourceOptimizer:
    def test_evaluate_over_provisioned(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=2000, actual_avg=200, actual_p95=400, unit="m",
        )
        rec = optimizer._evaluate_usage(usage)
        assert rec is not None
        assert rec.action == ActionType.DOWNSIZE
        assert rec.estimated_monthly_savings > 0

    def test_evaluate_under_provisioned(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=500, actual_avg=450, actual_p95=490, unit="m",
        )
        rec = optimizer._evaluate_usage(usage)
        assert rec is not None
        assert rec.action == ActionType.UPSIZE

    def test_evaluate_well_sized(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=1000, actual_avg=500, actual_p95=700, unit="m",
        )
        rec = optimizer._evaluate_usage(usage)
        assert rec is None  # 50% utilization → within range

    def test_evaluate_zero_request(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=0, actual_avg=0, actual_p95=0, unit="m",
        )
        assert optimizer._evaluate_usage(usage) is None

    def test_next_bracket_down_cpu(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=2000, actual_avg=200, actual_p95=300, unit="m",
        )
        val = optimizer._next_bracket_down(usage)
        assert val == 500  # 300 * 1.25 = 375 → next bracket ≥ 375 is 500

    def test_next_bracket_down_memory(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.MEMORY,
            requested=4096, actual_avg=100, actual_p95=200, unit="Mi",
        )
        val = optimizer._next_bracket_down(usage)
        assert val == 256  # 200 * 1.25 = 250 → next bracket ≥ 250 is 256

    def test_next_bracket_up_cpu(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=500, actual_avg=450, actual_p95=490, unit="m",
        )
        val = optimizer._next_bracket_up(usage)
        assert val == 1000

    def test_estimate_savings_cpu(self, optimizer):
        usage = ResourceUsage(
            service="svc", resource_type=ResourceType.CPU,
            requested=2000, actual_avg=200, actual_p95=300, unit="m",
        )
        savings = optimizer._estimate_savings(usage, 500)
        assert savings > 0
        # (2000 - 500) / 1000 * 0.03 * 730 = 1.5 * 0.03 * 730 ≈ 32.85
        assert abs(savings - 32.85) < 0.1

    def test_spot_recommendations(self, optimizer):
        cpu_usage = [
            ResourceUsage(
                service="metrics-collector", resource_type=ResourceType.CPU,
                requested=1000, actual_avg=300, actual_p95=500, unit="m",
            ),
            ResourceUsage(
                service="anomaly-detector", resource_type=ResourceType.CPU,
                requested=1000, actual_avg=300, actual_p95=500, unit="m",
            ),
        ]
        recs = optimizer._spot_recommendations(cpu_usage)
        # metrics-collector is eligible, anomaly-detector is not
        assert len(recs) == 1
        assert recs[0].service == "metrics-collector"
        assert recs[0].action == ActionType.SPOT_CONVERT
