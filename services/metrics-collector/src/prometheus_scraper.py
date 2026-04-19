"""Prometheus scraper — queries PromQL and produces normalized metrics."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone

import httpx

from shared.logging import get_logger
from shared.schemas import MetricEvent

from .config import settings

logger = get_logger(__name__)

# Key metrics we scrape from Prometheus
PROMQL_QUERIES = {
    "http_request_duration_seconds": 'histogram_quantile(0.99, rate(http_request_duration_seconds_bucket[5m]))',
    "http_requests_total": "sum(rate(http_requests_total[5m])) by (service, status_code)",
    "http_error_rate": 'sum(rate(http_requests_total{status_code=~"5.."}[5m])) by (service) / sum(rate(http_requests_total[5m])) by (service)',
    "container_cpu_usage": 'sum(rate(container_cpu_usage_seconds_total[5m])) by (pod, namespace)',
    "container_memory_usage": "sum(container_memory_working_set_bytes) by (pod, namespace)",
    "kube_pod_status_ready": 'kube_pod_status_ready{condition="true"}',
    "node_cpu_utilisation": '1 - avg(rate(node_cpu_seconds_total{mode="idle"}[5m])) by (instance)',
    "node_memory_utilisation": "1 - (node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)",
}


async def scrape_prometheus(client: httpx.AsyncClient) -> list[MetricEvent]:
    """Execute PromQL queries and return normalized MetricEvents."""
    events: list[MetricEvent] = []
    now = datetime.now(timezone.utc)

    for metric_name, query in PROMQL_QUERIES.items():
        try:
            resp = await client.get(
                f"{settings.prometheus_url}/api/v1/query",
                params={"query": query},
            )
            resp.raise_for_status()
            data = resp.json()

            if data.get("status") != "success":
                logger.warning("prometheus_query_failed", metric=metric_name, response=data)
                continue

            for result in data.get("data", {}).get("result", []):
                labels = result.get("metric", {})
                value_pair = result.get("value", [0, "0"])
                value = float(value_pair[1]) if len(value_pair) > 1 else 0.0

                events.append(
                    MetricEvent(
                        timestamp=now,
                        source="prometheus",
                        metric_name=metric_name,
                        labels=labels,
                        value=value,
                        metric_type="gauge",
                        unit="ratio" if "rate" in metric_name or "utilisation" in metric_name else "",
                    )
                )

        except httpx.HTTPError as exc:
            logger.error("prometheus_scrape_error", metric=metric_name, error=str(exc))
        except Exception as exc:
            logger.error("prometheus_parse_error", metric=metric_name, error=str(exc))

    logger.info("prometheus_scrape_complete", events_count=len(events))
    return events
