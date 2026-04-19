"""Health Verifier — post-action health checks to validate healing succeeded.

Supported check types:
    - ``deployment_ready``  — K8s deployment has all replicas available
    - ``pod_running``       — Target pod is Running and Ready
    - ``http_probe``        — HTTP GET returns expected status code
    - ``prometheus_query``  — PromQL query value within expected range
    - ``composite``         — Multiple sub-checks, all must pass

Each check is polled on *interval* until *timeout* is reached.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import httpx
import kubernetes_asyncio as k8s

from shared.logging import get_logger

logger = get_logger(__name__)


class HealthVerifier:
    """Runs configurable health checks against Kubernetes and external probes."""

    def __init__(self, prometheus_url: str = ""):
        self._prometheus_url = prometheus_url

    async def verify(
        self,
        target: str,
        namespace: str,
        check_cfg: dict[str, Any],
        k8s_client: k8s.client.ApiClient | None = None,
    ) -> tuple[bool, str]:
        """
        Run a health check and return (passed, message).

        Polls every *interval* seconds until *timeout* is reached.
        """
        check_type = check_cfg.get("type", "deployment_ready")
        timeout = _parse_duration(check_cfg.get("timeout", "120s"))
        interval = _parse_duration(check_cfg.get("interval", "10s"))
        deadline = time.monotonic() + timeout

        last_message = ""
        while time.monotonic() < deadline:
            try:
                passed, msg = await self._run_check(
                    check_type, target, namespace, check_cfg, k8s_client,
                )
                if passed:
                    logger.info(
                        "health_check_passed",
                        target=target,
                        check_type=check_type,
                        message=msg,
                    )
                    return True, msg
                last_message = msg
            except Exception as exc:
                last_message = f"Check error: {exc}"
                logger.debug(
                    "health_check_attempt_failed",
                    target=target,
                    check_type=check_type,
                    error=str(exc),
                )

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(interval, remaining))

        logger.warning(
            "health_check_failed",
            target=target,
            check_type=check_type,
            timeout=timeout,
            last_message=last_message,
        )
        return False, f"Health check timed out after {timeout}s: {last_message}"

    async def _run_check(
        self,
        check_type: str,
        target: str,
        namespace: str,
        cfg: dict[str, Any],
        k8s_client: k8s.client.ApiClient | None,
    ) -> tuple[bool, str]:
        if check_type == "deployment_ready":
            return await self._check_deployment_ready(target, namespace, k8s_client)
        elif check_type == "pod_running":
            return await self._check_pod_running(target, namespace, k8s_client)
        elif check_type == "http_probe":
            return await self._check_http_probe(cfg)
        elif check_type == "prometheus_query":
            return await self._check_prometheus(cfg)
        elif check_type == "composite":
            return await self._check_composite(target, namespace, cfg, k8s_client)
        else:
            return False, f"Unknown check type: {check_type}"

    # ------------------------------------------------------------------
    # Check implementations
    # ------------------------------------------------------------------

    async def _check_deployment_ready(
        self,
        name: str,
        namespace: str,
        k8s_client: k8s.client.ApiClient | None,
    ) -> tuple[bool, str]:
        """All desired replicas are available and up-to-date."""
        if k8s_client is None:
            return False, "No K8s client available"

        apps = k8s.client.AppsV1Api(k8s_client)
        deploy = await apps.read_namespaced_deployment(name=name, namespace=namespace)
        status = deploy.status
        desired = deploy.spec.replicas or 1
        available = status.available_replicas or 0
        updated = status.updated_replicas or 0
        unavailable = status.unavailable_replicas or 0

        if available >= desired and updated >= desired and unavailable == 0:
            return True, f"Deployment {name}: {available}/{desired} replicas ready"
        return False, (
            f"Deployment {name}: {available}/{desired} available, "
            f"{updated}/{desired} updated, {unavailable} unavailable"
        )

    async def _check_pod_running(
        self,
        name: str,
        namespace: str,
        k8s_client: k8s.client.ApiClient | None,
    ) -> tuple[bool, str]:
        """Pod is in Running phase with all containers ready."""
        if k8s_client is None:
            return False, "No K8s client available"

        core = k8s.client.CoreV1Api(k8s_client)
        pod = await core.read_namespaced_pod(name=name, namespace=namespace)
        phase = pod.status.phase

        if phase != "Running":
            return False, f"Pod {name} phase: {phase}"

        containers = pod.status.container_statuses or []
        not_ready = [c.name for c in containers if not c.ready]
        if not_ready:
            return False, f"Pod {name} containers not ready: {', '.join(not_ready)}"

        return True, f"Pod {name} running, all {len(containers)} containers ready"

    async def _check_http_probe(
        self,
        cfg: dict[str, Any],
    ) -> tuple[bool, str]:
        """HTTP GET against a URL, optionally checking status code and body."""
        url = cfg.get("url", "")
        if not url:
            return False, "No URL configured for HTTP probe"

        expected_status = cfg.get("expected_status", 200)
        expected_body_contains = cfg.get("body_contains", "")
        timeout_per_request = cfg.get("request_timeout", 5)

        async with httpx.AsyncClient(timeout=timeout_per_request, verify=False) as client:
            resp = await client.get(url)

        if resp.status_code != expected_status:
            return False, f"HTTP {resp.status_code} (expected {expected_status})"

        if expected_body_contains and expected_body_contains not in resp.text:
            return False, f"Response body missing expected content"

        return True, f"HTTP {resp.status_code} OK"

    async def _check_prometheus(
        self,
        cfg: dict[str, Any],
    ) -> tuple[bool, str]:
        """Run a PromQL instant query and check value against threshold."""
        query = cfg.get("query", "")
        if not query or not self._prometheus_url:
            return False, "Prometheus query or URL not configured"

        max_value = cfg.get("max_value")
        min_value = cfg.get("min_value")

        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(
                f"{self._prometheus_url}/api/v1/query",
                params={"query": query},
            )
            resp.raise_for_status()
            data = resp.json()

        results = data.get("data", {}).get("result", [])
        if not results:
            return False, f"PromQL returned no results for: {query}"

        value = float(results[0]["value"][1])

        if max_value is not None and value > float(max_value):
            return False, f"PromQL value {value:.2f} exceeds max {max_value}"
        if min_value is not None and value < float(min_value):
            return False, f"PromQL value {value:.2f} below min {min_value}"

        return True, f"PromQL value {value:.2f} within bounds"

    async def _check_composite(
        self,
        target: str,
        namespace: str,
        cfg: dict[str, Any],
        k8s_client: k8s.client.ApiClient | None,
    ) -> tuple[bool, str]:
        """Run multiple sub-checks; all must pass."""
        sub_checks = cfg.get("checks", [])
        if not sub_checks:
            return False, "No sub-checks configured"

        messages: list[str] = []
        all_passed = True

        for sub in sub_checks:
            passed, msg = await self._run_check(
                sub.get("type", "deployment_ready"),
                target, namespace, sub, k8s_client,
            )
            messages.append(f"{sub.get('type')}: {msg}")
            if not passed:
                all_passed = False

        combined = "; ".join(messages)
        return all_passed, combined


def _parse_duration(s: str | int | float) -> float:
    if isinstance(s, (int, float)):
        return float(s)
    s = str(s).strip().lower()
    if s.endswith("m"):
        return float(s[:-1]) * 60
    if s.endswith("h"):
        return float(s[:-1]) * 3600
    if s.endswith("s"):
        return float(s[:-1])
    return float(s)
