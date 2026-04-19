"""CloudWatch metrics scraper — pulls AWS metrics via boto3."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import boto3

from shared.logging import get_logger
from shared.schemas import MetricEvent

from .config import settings

logger = get_logger(__name__)

# Metrics to pull per AWS namespace
CLOUDWATCH_METRICS: dict[str, list[dict[str, Any]]] = {
    "AWS/EKS": [
        {"MetricName": "cluster_failed_node_count", "Stat": "Maximum"},
        {"MetricName": "node_cpu_utilization", "Stat": "Average"},
        {"MetricName": "node_memory_utilization", "Stat": "Average"},
    ],
    "AWS/RDS": [
        {"MetricName": "CPUUtilization", "Stat": "Average"},
        {"MetricName": "FreeStorageSpace", "Stat": "Minimum"},
        {"MetricName": "DatabaseConnections", "Stat": "Maximum"},
        {"MetricName": "ReadLatency", "Stat": "Average"},
        {"MetricName": "WriteLatency", "Stat": "Average"},
    ],
    "AWS/ElastiCache": [
        {"MetricName": "EngineCPUUtilization", "Stat": "Average"},
        {"MetricName": "DatabaseMemoryUsagePercentage", "Stat": "Average"},
        {"MetricName": "Evictions", "Stat": "Sum"},
        {"MetricName": "CurrConnections", "Stat": "Maximum"},
    ],
    "AWS/Kafka": [
        {"MetricName": "UnderReplicatedPartitions", "Stat": "Maximum"},
        {"MetricName": "ActiveControllerCount", "Stat": "Maximum"},
        {"MetricName": "OfflinePartitionsCount", "Stat": "Maximum"},
        {"MetricName": "KafkaDataLogsDiskUsed", "Stat": "Average"},
    ],
}


def scrape_cloudwatch() -> list[MetricEvent]:
    """Pull metrics from CloudWatch (synchronous — runs in executor)."""
    client = boto3.client("cloudwatch", region_name=settings.aws_region)
    events: list[MetricEvent] = []
    now = datetime.now(timezone.utc)
    start_time = now - timedelta(minutes=5)

    for namespace in settings.cw_namespace_list:
        metrics_config = CLOUDWATCH_METRICS.get(namespace, [])
        if not metrics_config:
            continue

        metric_queries = []
        for idx, cfg in enumerate(metrics_config):
            metric_queries.append(
                {
                    "Id": f"m{idx}",
                    "MetricStat": {
                        "Metric": {
                            "Namespace": namespace,
                            "MetricName": cfg["MetricName"],
                        },
                        "Period": 60,
                        "Stat": cfg["Stat"],
                    },
                    "ReturnData": True,
                }
            )

        try:
            response = client.get_metric_data(
                MetricDataQueries=metric_queries,
                StartTime=start_time,
                EndTime=now,
            )

            for idx, result in enumerate(response.get("MetricDataResults", [])):
                values = result.get("Values", [])
                if not values:
                    continue
                latest_value = values[0]  # Most recent first

                events.append(
                    MetricEvent(
                        timestamp=now,
                        source="cloudwatch",
                        metric_name=metrics_config[idx]["MetricName"],
                        labels={"namespace": namespace},
                        value=latest_value,
                        metric_type="gauge",
                        unit=result.get("Unit", ""),
                    )
                )

        except Exception as exc:
            logger.error(
                "cloudwatch_scrape_error", namespace=namespace, error=str(exc)
            )

    logger.info("cloudwatch_scrape_complete", events_count=len(events))
    return events
