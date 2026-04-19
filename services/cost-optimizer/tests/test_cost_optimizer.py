"""Tests for the Cost Optimizer service."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.analyzer import (
    CostAnalyzer,
    _estimate_ebs_monthly_cost,
    _estimate_ec2_hourly_cost,
)
from src.scheduler import DevScheduler


# ── Pricing Helper Tests ─────────────────────────────────────


class TestPricingHelpers:
    def test_known_ec2_price(self):
        assert _estimate_ec2_hourly_cost("t3.micro") == 0.0104
        assert _estimate_ec2_hourly_cost("m5.large") == 0.096

    def test_unknown_ec2_price_fallback(self):
        assert _estimate_ec2_hourly_cost("x99.metal") == 0.10

    def test_ebs_gp3_pricing(self):
        cost = _estimate_ebs_monthly_cost("gp3", 100)
        assert cost == 8.0  # 0.08 * 100

    def test_ebs_sc1_pricing(self):
        cost = _estimate_ebs_monthly_cost("sc1", 500)
        assert cost == 7.5  # 0.015 * 500

    def test_ebs_unknown_type_fallback(self):
        cost = _estimate_ebs_monthly_cost("unknown", 50)
        assert cost == 5.0  # 0.10 * 50


# ── Dev Scheduler Tests ──────────────────────────────────────


class TestDevScheduler:
    @patch("src.scheduler.boto3")
    def test_is_off_hours_weekend(self, mock_boto3):
        """Saturday should be off-hours."""
        scheduler = DevScheduler()
        # Mock a Saturday
        with patch("src.scheduler.datetime") as mock_dt:
            mock_now = MagicMock()
            mock_now.hour = 12
            mock_now.weekday.return_value = 5  # Saturday
            mock_dt.now.return_value = mock_now
            mock_dt.side_effect = lambda *a, **kw: datetime(*a, **kw)

            assert scheduler.is_off_hours() is True

    @patch("src.scheduler.boto3")
    def test_is_off_hours_weekday_night(self, mock_boto3):
        """22:00 UTC on a weekday should be off-hours."""
        scheduler = DevScheduler()
        with patch("src.scheduler.datetime") as mock_dt:
            mock_now = MagicMock()
            mock_now.hour = 22
            mock_now.weekday.return_value = 1  # Tuesday
            mock_dt.now.return_value = mock_now
            mock_dt.side_effect = lambda *a, **kw: datetime(*a, **kw)

            assert scheduler.is_off_hours() is True

    @patch("src.scheduler.boto3")
    def test_is_business_hours_weekday(self, mock_boto3):
        """10:00 UTC on a weekday should NOT be off-hours."""
        scheduler = DevScheduler()
        with patch("src.scheduler.datetime") as mock_dt:
            mock_now = MagicMock()
            mock_now.hour = 10
            mock_now.weekday.return_value = 2  # Wednesday
            mock_dt.now.return_value = mock_now
            mock_dt.side_effect = lambda *a, **kw: datetime(*a, **kw)

            assert scheduler.is_off_hours() is False


# ── Cost Analyzer Tests ──────────────────────────────────────


class TestCostAnalyzer:
    @patch("src.analyzer.boto3")
    def test_unattached_ebs_detection(self, mock_boto3):
        """Volumes available for >30 days should produce recommendations."""
        mock_ec2 = MagicMock()
        mock_boto3.client.return_value = mock_ec2

        paginator = MagicMock()
        mock_ec2.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {
                "Volumes": [
                    {
                        "VolumeId": "vol-abc123",
                        "Size": 100,
                        "VolumeType": "gp3",
                        "Status": "available",
                        "CreateTime": datetime(2024, 1, 1, tzinfo=timezone.utc),
                    }
                ]
            }
        ]

        analyzer = CostAnalyzer()
        analyzer.ec2 = mock_ec2
        results = analyzer._check_unattached_ebs()

        assert len(results) >= 1
        assert results[0]["resource_id"] == "vol-abc123"
        assert results[0]["recommendation"] == "delete"
        assert results[0]["estimated_monthly_savings"] == 8.0

    @patch("src.analyzer.boto3")
    def test_old_snapshots_detection(self, mock_boto3):
        """Snapshots >90 days old with no AMI reference should be flagged."""
        mock_ec2 = MagicMock()
        mock_boto3.client.return_value = mock_ec2

        # No AMIs
        mock_ec2.describe_images.return_value = {"Images": []}

        paginator = MagicMock()
        mock_ec2.get_paginator.return_value = paginator
        paginator.paginate.return_value = [
            {
                "Snapshots": [
                    {
                        "SnapshotId": "snap-old",
                        "StartTime": datetime(2023, 1, 1, tzinfo=timezone.utc),
                        "VolumeSize": 50,
                    }
                ]
            }
        ]

        analyzer = CostAnalyzer()
        analyzer.ec2 = mock_ec2
        results = analyzer._check_old_snapshots()

        assert len(results) == 1
        assert results[0]["resource_id"] == "snap-old"
        assert results[0]["recommendation"] == "delete"
