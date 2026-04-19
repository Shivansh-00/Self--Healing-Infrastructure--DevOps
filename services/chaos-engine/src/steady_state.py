"""Steady-State Hypothesis Engine — verifies system health before/during/after chaos."""

from __future__ import annotations

import asyncio
from typing import Any

import httpx
from prometheus_client import Counter, Histogram

from shared.logging import get_logger

from .config import settings
from .schemas import (
    ProbeResult,
    ProbeType,
    SteadyStateCheckResult,
    SteadyStateHypothesis,
    SteadyStateProbe,
    SteadyStateResult,
)

logger = get_logger(__name__)

# ── Metrics ──────────────────────────────────────────────────

PROBE_DURATION = Histogram(
    "chaos_steady_state_probe_duration_seconds",
    "Duration of steady-state probe execution",
    ["probe_name", "probe_type"],
)
PROBE_RESULTS = Counter(
    "chaos_steady_state_probe_results_total",
    "Steady-state probe results",
    ["probe_name", "result"],
)

# ── Default hypotheses for the self-healing platform ─────────

DEFAULT_SERVICE_PROBES: list[SteadyStateProbe] = [
    SteadyStateProbe(
        name="api-gateway-healthy",
        probe_type=ProbeType.HTTP,
        target=f"{settings.api_gateway_url}/healthz",
        expected={"status": "healthy"},
        timeout_seconds=10,
    ),
    SteadyStateProbe(
        name="anomaly-detector-healthy",
        probe_type=ProbeType.HTTP,
        target=f"{settings.anomaly_detector_url}/healthz",
        expected={"status": "healthy"},
        timeout_seconds=10,
    ),
    SteadyStateProbe(
        name="healing-controller-healthy",
        probe_type=ProbeType.HTTP,
        target=f"{settings.healing_controller_url}/healthz",
        expected={"status": "healthy"},
        timeout_seconds=10,
    ),
    SteadyStateProbe(
        name="error-rate-below-threshold",
        probe_type=ProbeType.PROMETHEUS,
        target=(
            'sum(rate(http_requests_total{namespace="self-healing",'
            'status=~"5.."}[2m])) / '
            'sum(rate(http_requests_total{namespace="self-healing"}[2m]))'
        ),
        expected={"max": 0.05},
        tolerance=0.02,
        timeout_seconds=15,
    ),
    SteadyStateProbe(
        name="p99-latency-acceptable",
        probe_type=ProbeType.PROMETHEUS,
        target=(
            'histogram_quantile(0.99, sum(rate('
            'http_request_duration_seconds_bucket{namespace="self-healing"}'
            '[2m])) by (le))'
        ),
        expected={"max": 2.0},
        tolerance=0.5,
        timeout_seconds=15,
    ),
]

DEFAULT_HYPOTHESIS = SteadyStateHypothesis(
    description="All platform services healthy, error rate < 5%, p99 latency < 2s",
    probes=DEFAULT_SERVICE_PROBES,
)


# ── Probe Executors ──────────────────────────────────────────

async def _execute_http_probe(
    probe: SteadyStateProbe, client: httpx.AsyncClient,
) -> ProbeResult:
    """Execute an HTTP probe — check endpoint returns expected status."""
    import time

    start = time.monotonic()
    try:
        resp = await client.get(probe.target, timeout=probe.timeout_seconds)
        elapsed_ms = (time.monotonic() - start) * 1000

        if resp.status_code >= 400:
            return ProbeResult(
                probe_name=probe.name,
                result=SteadyStateResult.FAILED,
                actual_value=resp.status_code,
                expected_value="2xx/3xx",
                message=f"HTTP {resp.status_code}",
                duration_ms=elapsed_ms,
            )

        body = resp.json()
        expected = probe.expected
        if isinstance(expected, dict) and "status" in expected:
            actual_status = body.get("status", "")
            if actual_status == expected["status"]:
                return ProbeResult(
                    probe_name=probe.name,
                    result=SteadyStateResult.PASSED,
                    actual_value=actual_status,
                    expected_value=expected["status"],
                    duration_ms=elapsed_ms,
                )
            return ProbeResult(
                probe_name=probe.name,
                result=SteadyStateResult.FAILED,
                actual_value=actual_status,
                expected_value=expected["status"],
                message=f"Status mismatch: {actual_status}",
                duration_ms=elapsed_ms,
            )

        return ProbeResult(
            probe_name=probe.name,
            result=SteadyStateResult.PASSED,
            actual_value=body,
            expected_value=expected,
            duration_ms=elapsed_ms,
        )

    except (httpx.RequestError, httpx.TimeoutException) as exc:
        elapsed_ms = (time.monotonic() - start) * 1000
        return ProbeResult(
            probe_name=probe.name,
            result=SteadyStateResult.FAILED,
            message=f"Request error: {exc}",
            duration_ms=elapsed_ms,
        )


async def _execute_prometheus_probe(
    probe: SteadyStateProbe, client: httpx.AsyncClient,
) -> ProbeResult:
    """Execute a Prometheus instant query probe."""
    import time

    start = time.monotonic()
    try:
        resp = await client.get(
            f"{settings.prometheus_url}/api/v1/query",
            params={"query": probe.target},
            timeout=probe.timeout_seconds,
        )
        elapsed_ms = (time.monotonic() - start) * 1000

        data = resp.json()
        if data.get("status") != "success":
            return ProbeResult(
                probe_name=probe.name,
                result=SteadyStateResult.FAILED,
                message=f"Prometheus query failed: {data.get('error', 'unknown')}",
                duration_ms=elapsed_ms,
            )

        results = data.get("data", {}).get("result", [])
        if not results:
            return ProbeResult(
                probe_name=probe.name,
                result=SteadyStateResult.PASSED,
                actual_value=0,
                expected_value=probe.expected,
                message="No data returned (defaulting to 0)",
                duration_ms=elapsed_ms,
            )

        value = float(results[0]["value"][1])
        expected = probe.expected

        if isinstance(expected, dict):
            if "max" in expected:
                threshold = expected["max"] + probe.tolerance
                passed = value <= threshold
            elif "min" in expected:
                threshold = expected["min"] - probe.tolerance
                passed = value >= threshold
            elif "equals" in expected:
                passed = abs(value - expected["equals"]) <= probe.tolerance
            else:
                passed = True
        else:
            passed = abs(value - float(expected)) <= probe.tolerance

        return ProbeResult(
            probe_name=probe.name,
            result=SteadyStateResult.PASSED if passed else SteadyStateResult.FAILED,
            actual_value=value,
            expected_value=expected,
            message="" if passed else f"Value {value} outside expected range",
            duration_ms=elapsed_ms,
        )

    except (httpx.RequestError, httpx.TimeoutException, ValueError) as exc:
        elapsed_ms = (time.monotonic() - start) * 1000
        return ProbeResult(
            probe_name=probe.name,
            result=SteadyStateResult.ERROR,
            message=str(exc),
            duration_ms=elapsed_ms,
        )


async def _execute_kubernetes_probe(
    probe: SteadyStateProbe, client: httpx.AsyncClient,
) -> ProbeResult:
    """Execute a Kubernetes resource probe — check pods/deployments."""
    import time

    start = time.monotonic()
    try:
        from kubernetes_asyncio import client as k8s_client, config as k8s_config

        if settings.kube_in_cluster:
            k8s_config.load_incluster_config()
        else:
            await k8s_config.load_kube_config()

        v1 = k8s_client.AppsV1Api()
        parts = probe.target.split("/")  # namespace/deployment-name
        namespace = parts[0] if len(parts) > 1 else settings.kube_namespace
        name = parts[-1]

        dep = await v1.read_namespaced_deployment(name, namespace)
        elapsed_ms = (time.monotonic() - start) * 1000

        ready = dep.status.ready_replicas or 0
        desired = dep.spec.replicas or 1

        passed = ready >= desired
        return ProbeResult(
            probe_name=probe.name,
            result=SteadyStateResult.PASSED if passed else SteadyStateResult.FAILED,
            actual_value={"ready": ready, "desired": desired},
            expected_value={"ready_gte": desired},
            message="" if passed else f"Only {ready}/{desired} replicas ready",
            duration_ms=elapsed_ms,
        )

    except Exception as exc:
        elapsed_ms = (time.monotonic() - start) * 1000
        return ProbeResult(
            probe_name=probe.name,
            result=SteadyStateResult.ERROR,
            message=str(exc),
            duration_ms=elapsed_ms,
        )


_PROBE_EXECUTORS = {
    ProbeType.HTTP: _execute_http_probe,
    ProbeType.PROMETHEUS: _execute_prometheus_probe,
    ProbeType.KUBERNETES: _execute_kubernetes_probe,
}


# ── Main Engine ──────────────────────────────────────────────

class SteadyStateEngine:
    """Executes steady-state hypotheses and evaluates system health."""

    def __init__(self) -> None:
        self._client: httpx.AsyncClient | None = None

    async def start(self) -> None:
        self._client = httpx.AsyncClient(
            follow_redirects=True,
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )

    async def stop(self) -> None:
        if self._client:
            await self._client.aclose()
            self._client = None

    async def check(
        self,
        hypothesis: SteadyStateHypothesis | None = None,
    ) -> SteadyStateCheckResult:
        """Run all probes in a hypothesis and return aggregate result."""
        hypothesis = hypothesis or DEFAULT_HYPOTHESIS
        if not self._client:
            await self.start()
        assert self._client is not None

        probe_results: list[ProbeResult] = []
        tasks = []

        for probe in hypothesis.probes:
            executor = _PROBE_EXECUTORS.get(probe.probe_type)
            if executor is None:
                probe_results.append(ProbeResult(
                    probe_name=probe.name,
                    result=SteadyStateResult.SKIPPED,
                    message=f"No executor for probe type: {probe.probe_type}",
                ))
                continue
            tasks.append(self._execute_with_retry(executor, probe))

        if tasks:
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for r in results:
                if isinstance(r, Exception):
                    probe_results.append(ProbeResult(
                        probe_name="unknown",
                        result=SteadyStateResult.ERROR,
                        message=str(r),
                    ))
                else:
                    probe_results.append(r)

        # Record metrics
        for pr in probe_results:
            PROBE_RESULTS.labels(probe_name=pr.probe_name, result=pr.result.value).inc()

        # Determine overall result
        if any(pr.result == SteadyStateResult.FAILED for pr in probe_results):
            overall = SteadyStateResult.FAILED
        elif any(pr.result == SteadyStateResult.ERROR for pr in probe_results):
            overall = SteadyStateResult.ERROR
        elif all(pr.result == SteadyStateResult.SKIPPED for pr in probe_results):
            overall = SteadyStateResult.SKIPPED
        else:
            overall = SteadyStateResult.PASSED

        result = SteadyStateCheckResult(
            hypothesis=hypothesis.description,
            overall=overall,
            probe_results=probe_results,
        )

        logger.info(
            "steady_state_check",
            overall=overall.value,
            passed=sum(1 for p in probe_results if p.result == SteadyStateResult.PASSED),
            failed=sum(1 for p in probe_results if p.result == SteadyStateResult.FAILED),
            total=len(probe_results),
        )

        return result

    async def _execute_with_retry(
        self,
        executor,
        probe: SteadyStateProbe,
    ) -> ProbeResult:
        """Execute a probe with configurable retries."""
        last_result: ProbeResult | None = None
        for attempt in range(settings.steady_state_retries):
            with PROBE_DURATION.labels(
                probe_name=probe.name, probe_type=probe.probe_type.value,
            ).time():
                result = await executor(probe, self._client)

            if result.result == SteadyStateResult.PASSED:
                return result

            last_result = result
            if attempt < settings.steady_state_retries - 1:
                await asyncio.sleep(settings.steady_state_retry_delay)
                logger.debug(
                    "steady_state_probe_retry",
                    probe=probe.name,
                    attempt=attempt + 1,
                    result=result.result.value,
                )

        return last_result or ProbeResult(
            probe_name=probe.name,
            result=SteadyStateResult.ERROR,
            message="All retries exhausted",
        )

    async def wait_for_steady_state(
        self,
        hypothesis: SteadyStateHypothesis | None = None,
        timeout_seconds: int | None = None,
        check_interval: float = 5.0,
    ) -> SteadyStateCheckResult:
        """Wait until steady state is achieved or timeout."""
        timeout = timeout_seconds or settings.steady_state_timeout_seconds
        deadline = asyncio.get_event_loop().time() + timeout
        last_result: SteadyStateCheckResult | None = None

        while asyncio.get_event_loop().time() < deadline:
            result = await self.check(hypothesis)
            if result.overall == SteadyStateResult.PASSED:
                return result
            last_result = result
            remaining = deadline - asyncio.get_event_loop().time()
            if remaining > check_interval:
                await asyncio.sleep(check_interval)
            else:
                break

        logger.warning(
            "steady_state_timeout",
            timeout_seconds=timeout,
            last_overall=last_result.overall.value if last_result else "none",
        )
        return last_result or SteadyStateCheckResult(
            hypothesis=(hypothesis or DEFAULT_HYPOTHESIS).description,
            overall=SteadyStateResult.FAILED,
            probe_results=[],
        )
