"""Tests for the SteadyStateEngine."""

from __future__ import annotations

import os
import sys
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


class TestSteadyStateEngine:
    """Unit tests for SteadyStateEngine probes and hypothesis checks."""

    def test_default_hypothesis_exists(self):
        from src.steady_state import DEFAULT_HYPOTHESIS

        assert DEFAULT_HYPOTHESIS is not None
        assert len(DEFAULT_HYPOTHESIS.probes) == 5
        assert DEFAULT_HYPOTHESIS.description

    def test_default_probes_types(self):
        from src.schemas import ProbeType
        from src.steady_state import DEFAULT_SERVICE_PROBES

        http_probes = [p for p in DEFAULT_SERVICE_PROBES if p.probe_type == ProbeType.HTTP]
        prom_probes = [p for p in DEFAULT_SERVICE_PROBES if p.probe_type == ProbeType.PROMETHEUS]

        assert len(http_probes) == 3
        assert len(prom_probes) == 2

    @pytest.mark.asyncio
    async def test_http_probe_success(self):
        from src.schemas import ProbeType, SteadyStateProbe, SteadyStateResult
        from src.steady_state import SteadyStateEngine

        engine = SteadyStateEngine()

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"status": "healthy"}

        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_response)
        engine._client = mock_client

        probe = SteadyStateProbe(
            name="test-http",
            probe_type=ProbeType.HTTP,
            target="http://localhost:8000/healthz",
            expected={"status": "healthy"},
        )

        result = await engine._execute_http_probe(probe)

        assert result.result == SteadyStateResult.PASSED
        assert result.probe_name == "test-http"

    @pytest.mark.asyncio
    async def test_http_probe_failure_wrong_status(self):
        from src.schemas import ProbeType, SteadyStateProbe, SteadyStateResult
        from src.steady_state import SteadyStateEngine

        engine = SteadyStateEngine()

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"status": "degraded"}

        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_response)
        engine._client = mock_client

        probe = SteadyStateProbe(
            name="test-http-fail",
            probe_type=ProbeType.HTTP,
            target="http://localhost:8000/healthz",
            expected={"status": "healthy"},
        )

        result = await engine._execute_http_probe(probe)

        assert result.result == SteadyStateResult.FAILED

    @pytest.mark.asyncio
    async def test_http_probe_network_error(self):
        from src.schemas import ProbeType, SteadyStateProbe, SteadyStateResult
        from src.steady_state import SteadyStateEngine

        engine = SteadyStateEngine()

        mock_client = AsyncMock()
        mock_client.get = AsyncMock(side_effect=Exception("Connection refused"))
        engine._client = mock_client

        probe = SteadyStateProbe(
            name="test-http-error",
            probe_type=ProbeType.HTTP,
            target="http://localhost:8000/healthz",
            expected={"status": "healthy"},
        )

        result = await engine._execute_http_probe(probe)

        assert result.result == SteadyStateResult.ERROR
        assert "Connection refused" in result.message

    @pytest.mark.asyncio
    async def test_prometheus_probe_max_condition(self):
        from src.schemas import ProbeType, SteadyStateProbe, SteadyStateResult
        from src.steady_state import SteadyStateEngine

        engine = SteadyStateEngine()

        # Prometheus returns a value below max threshold
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "data": {"result": [{"value": [1234567890, "0.02"]}]},
        }

        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_response)
        engine._client = mock_client

        probe = SteadyStateProbe(
            name="test-prom",
            probe_type=ProbeType.PROMETHEUS,
            target='rate(http_errors_total[5m])',
            expected={"max": 0.05},
        )

        result = await engine._execute_prometheus_probe(probe)

        assert result.result == SteadyStateResult.PASSED
        assert float(result.actual_value) == 0.02

    @pytest.mark.asyncio
    async def test_prometheus_probe_exceeds_max(self):
        from src.schemas import ProbeType, SteadyStateProbe, SteadyStateResult
        from src.steady_state import SteadyStateEngine

        engine = SteadyStateEngine()

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            "data": {"result": [{"value": [1234567890, "0.15"]}]},
        }

        mock_client = AsyncMock()
        mock_client.get = AsyncMock(return_value=mock_response)
        engine._client = mock_client

        probe = SteadyStateProbe(
            name="test-prom-fail",
            probe_type=ProbeType.PROMETHEUS,
            target='rate(http_errors_total[5m])',
            expected={"max": 0.05},
        )

        result = await engine._execute_prometheus_probe(probe)

        assert result.result == SteadyStateResult.FAILED

    @pytest.mark.asyncio
    async def test_check_aggregates_probes(self):
        from src.schemas import SteadyStateResult
        from src.steady_state import SteadyStateEngine

        engine = SteadyStateEngine()

        # Mock all probes to succeed
        async def _mock_execute(probe):
            from src.schemas import ProbeResult
            return ProbeResult(
                probe_name=probe.name,
                result=SteadyStateResult.PASSED,
                actual_value="ok",
                expected_value=probe.expected,
            )

        engine._execute_with_retry = _mock_execute

        result = await engine.check()

        assert result.overall == SteadyStateResult.PASSED
        assert len(result.probe_results) == 5

    @pytest.mark.asyncio
    async def test_check_fails_if_any_probe_fails(self):
        from src.schemas import ProbeResult, SteadyStateResult
        from src.steady_state import SteadyStateEngine

        engine = SteadyStateEngine()

        call_count = 0

        async def _mock_execute(probe):
            nonlocal call_count
            call_count += 1
            # Fail the third probe
            status = SteadyStateResult.FAILED if call_count == 3 else SteadyStateResult.PASSED
            return ProbeResult(
                probe_name=probe.name,
                result=status,
                actual_value="test",
                expected_value=probe.expected,
            )

        engine._execute_with_retry = _mock_execute

        result = await engine.check()

        assert result.overall == SteadyStateResult.FAILED
