"""Tests for the Metrics Collector service."""

from __future__ import annotations

import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

_service_root = str(Path(__file__).resolve().parent.parent)
_project_root = str(Path(__file__).resolve().parent.parent.parent.parent)
for p in [_service_root, _project_root]:
    if p not in sys.path:
        sys.path.insert(0, p)

os.environ.setdefault("DATABASE_URL", "postgresql+asyncpg://test:test@localhost/test")
os.environ.setdefault("REDIS_HOST", "localhost")

from src.config import Settings


# ── Config Tests ─────────────────────────────────────────────


class TestMetricsCollectorConfig:
    def test_default_port(self):
        s = Settings()
        assert s.port == 8001

    def test_default_scrape_intervals(self):
        s = Settings()
        assert s.prometheus_scrape_interval_seconds == 15
        assert s.cloudwatch_scrape_interval_seconds == 60

    def test_ring_buffer_size(self):
        s = Settings()
        assert s.ring_buffer_size == 10000


# ── Prometheus Scraper Tests ─────────────────────────────────


class TestPrometheusScraper:
    @pytest.mark.asyncio
    async def test_scrape_returns_metrics_on_success(self):
        from src.prometheus_scraper import PrometheusScraper

        scraper = PrometheusScraper()
        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "status": "success",
            "data": {
                "resultType": "vector",
                "result": [
                    {
                        "metric": {"instance": "node-1"},
                        "value": [1700000000, "72.5"],
                    }
                ],
            },
        }
        mock_client.get = AsyncMock(return_value=mock_response)

        results = await scraper._query_prometheus(
            mock_client, "test_query", "test_metric"
        )
        assert len(results) == 1
        assert results[0]["value"] == 72.5

    @pytest.mark.asyncio
    async def test_scrape_handles_http_error(self):
        from src.prometheus_scraper import PrometheusScraper

        scraper = PrometheusScraper()
        mock_client = AsyncMock()
        mock_response = MagicMock()
        mock_response.status_code = 500
        mock_response.text = "Internal Server Error"
        mock_client.get = AsyncMock(return_value=mock_response)

        results = await scraper._query_prometheus(
            mock_client, "test_query", "test_metric"
        )
        assert results == []


# ── CloudWatch Scraper Tests ─────────────────────────────────


class TestCloudWatchScraper:
    @patch("src.cloudwatch_scraper.boto3")
    def test_scraper_creates_client(self, mock_boto3):
        from src.cloudwatch_scraper import CloudWatchScraper

        scraper = CloudWatchScraper()
        assert scraper.client is not None
