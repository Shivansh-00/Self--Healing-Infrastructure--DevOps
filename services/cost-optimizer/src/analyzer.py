"""Cost analysis engine — AWS cost exploration and optimization recommendations."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import boto3

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)


class CostAnalyzer:
    """Analyzes AWS resources for cost optimization opportunities."""

    def __init__(self):
        self.ec2 = boto3.client("ec2", region_name=settings.aws_region)
        self.cloudwatch = boto3.client("cloudwatch", region_name=settings.aws_region)
        self.rds = boto3.client("rds", region_name=settings.aws_region)
        self.ce = boto3.client("ce", region_name=settings.aws_region)

    async def run_full_analysis(self) -> dict[str, Any]:
        """Run all cost analysis checks and return a report."""
        import asyncio

        loop = asyncio.get_event_loop()

        results = {}
        checks = [
            ("idle_ec2", self._check_idle_ec2),
            ("oversized_rds", self._check_oversized_rds),
            ("unattached_ebs", self._check_unattached_ebs),
            ("old_snapshots", self._check_old_snapshots),
            ("cost_summary", self._get_cost_summary),
        ]

        for name, check_fn in checks:
            try:
                result = await loop.run_in_executor(None, check_fn)
                results[name] = result
            except Exception as exc:
                logger.error("cost_check_failed", check=name, error=str(exc))
                results[name] = {"error": str(exc)}

        # Aggregate savings
        total_monthly_savings = sum(
            item.get("estimated_monthly_savings", 0)
            for category in results.values()
            if isinstance(category, list)
            for item in category
        )
        results["total_estimated_monthly_savings"] = round(total_monthly_savings, 2)

        return results

    def _check_idle_ec2(self) -> list[dict[str, Any]]:
        """Find EC2 instances with avg CPU < threshold over N days."""
        recommendations = []
        now = datetime.now(timezone.utc)
        start = now - timedelta(days=settings.idle_days)

        paginator = self.ec2.get_paginator("describe_instances")
        for page in paginator.paginate(
            Filters=[{"Name": "instance-state-name", "Values": ["running"]}]
        ):
            for reservation in page["Reservations"]:
                for instance in reservation["Instances"]:
                    instance_id = instance["InstanceId"]
                    instance_type = instance["InstanceType"]

                    try:
                        stats = self.cloudwatch.get_metric_statistics(
                            Namespace="AWS/EC2",
                            MetricName="CPUUtilization",
                            Dimensions=[
                                {"Name": "InstanceId", "Value": instance_id}
                            ],
                            StartTime=start,
                            EndTime=now,
                            Period=86400,
                            Statistics=["Average"],
                        )
                        datapoints = stats.get("Datapoints", [])
                        if not datapoints:
                            continue
                        avg_cpu = sum(d["Average"] for d in datapoints) / len(datapoints)

                        if avg_cpu < settings.idle_cpu_threshold:
                            # Estimate savings (simplified)
                            hourly_cost = _estimate_ec2_hourly_cost(instance_type)
                            monthly_savings = hourly_cost * 730  # hours/month

                            recommendations.append({
                                "resource_id": instance_id,
                                "resource_type": "EC2",
                                "instance_type": instance_type,
                                "avg_cpu_percent": round(avg_cpu, 2),
                                "recommendation": "terminate",
                                "reason": f"CPU avg {avg_cpu:.1f}% over {settings.idle_days} days",
                                "estimated_monthly_savings": round(monthly_savings, 2),
                            })
                    except Exception as exc:
                        logger.debug("ec2_check_error", instance=instance_id, error=str(exc))

        logger.info("idle_ec2_check_complete", found=len(recommendations))
        return recommendations

    def _check_oversized_rds(self) -> list[dict[str, Any]]:
        """Find RDS instances with low CPU utilization."""
        recommendations = []
        now = datetime.now(timezone.utc)
        start = now - timedelta(days=settings.idle_days)

        response = self.rds.describe_db_instances()
        for db in response.get("DBInstances", []):
            db_id = db["DBInstanceIdentifier"]
            db_class = db["DBInstanceClass"]

            try:
                stats = self.cloudwatch.get_metric_statistics(
                    Namespace="AWS/RDS",
                    MetricName="CPUUtilization",
                    Dimensions=[{"Name": "DBInstanceIdentifier", "Value": db_id}],
                    StartTime=start,
                    EndTime=now,
                    Period=86400,
                    Statistics=["Average"],
                )
                datapoints = stats.get("Datapoints", [])
                if not datapoints:
                    continue
                avg_cpu = sum(d["Average"] for d in datapoints) / len(datapoints)

                if avg_cpu < settings.oversized_rds_cpu_threshold:
                    recommendations.append({
                        "resource_id": db_id,
                        "resource_type": "RDS",
                        "instance_class": db_class,
                        "avg_cpu_percent": round(avg_cpu, 2),
                        "recommendation": "downsize",
                        "reason": f"CPU avg {avg_cpu:.1f}% — consider smaller instance class",
                        "estimated_monthly_savings": 0,  # Requires pricing API
                    })
            except Exception as exc:
                logger.debug("rds_check_error", db=db_id, error=str(exc))

        logger.info("oversized_rds_check_complete", found=len(recommendations))
        return recommendations

    def _check_unattached_ebs(self) -> list[dict[str, Any]]:
        """Find EBS volumes not attached to any instance."""
        recommendations = []
        now = datetime.now(timezone.utc)

        paginator = self.ec2.get_paginator("describe_volumes")
        for page in paginator.paginate(
            Filters=[{"Name": "status", "Values": ["available"]}]
        ):
            for vol in page["Volumes"]:
                create_time = vol["CreateTime"]
                days_unattached = (now - create_time).days

                if days_unattached >= settings.unattached_ebs_days:
                    size_gb = vol["Size"]
                    vol_type = vol["VolumeType"]
                    monthly_cost = _estimate_ebs_monthly_cost(vol_type, size_gb)

                    recommendations.append({
                        "resource_id": vol["VolumeId"],
                        "resource_type": "EBS",
                        "volume_type": vol_type,
                        "size_gb": size_gb,
                        "days_unattached": days_unattached,
                        "recommendation": "delete",
                        "reason": f"Unattached for {days_unattached} days",
                        "estimated_monthly_savings": round(monthly_cost, 2),
                    })

        logger.info("unattached_ebs_check_complete", found=len(recommendations))
        return recommendations

    def _check_old_snapshots(self) -> list[dict[str, Any]]:
        """Find old EBS snapshots not associated with AMIs."""
        recommendations = []
        now = datetime.now(timezone.utc)
        cutoff = now - timedelta(days=settings.old_snapshot_days)

        # Get all AMI snapshot IDs
        amis = self.ec2.describe_images(Owners=["self"])
        ami_snapshot_ids: set[str] = set()
        for ami in amis.get("Images", []):
            for bdm in ami.get("BlockDeviceMappings", []):
                ebs = bdm.get("Ebs", {})
                if "SnapshotId" in ebs:
                    ami_snapshot_ids.add(ebs["SnapshotId"])

        paginator = self.ec2.get_paginator("describe_snapshots")
        for page in paginator.paginate(OwnerIds=["self"]):
            for snap in page["Snapshots"]:
                snap_id = snap["SnapshotId"]
                start_time = snap["StartTime"]

                if start_time < cutoff and snap_id not in ami_snapshot_ids:
                    size_gb = snap["VolumeSize"]
                    monthly_cost = size_gb * 0.05  # ~$0.05/GB-month for snapshots

                    recommendations.append({
                        "resource_id": snap_id,
                        "resource_type": "Snapshot",
                        "size_gb": size_gb,
                        "age_days": (now - start_time).days,
                        "recommendation": "delete",
                        "reason": f"Snapshot is {(now - start_time).days} days old, no AMI reference",
                        "estimated_monthly_savings": round(monthly_cost, 2),
                    })

        logger.info("old_snapshots_check_complete", found=len(recommendations))
        return recommendations

    def _get_cost_summary(self) -> dict[str, Any]:
        """Get cost summary from AWS Cost Explorer for the last 30 days."""
        now = datetime.now(timezone.utc)
        start = (now - timedelta(days=30)).strftime("%Y-%m-%d")
        end = now.strftime("%Y-%m-%d")

        try:
            response = self.ce.get_cost_and_usage(
                TimePeriod={"Start": start, "End": end},
                Granularity="MONTHLY",
                Metrics=["BlendedCost", "UnblendedCost"],
                GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}],
            )

            services = []
            for group in response.get("ResultsByTime", [{}])[0].get("Groups", []):
                service_name = group["Keys"][0]
                cost = float(group["Metrics"]["BlendedCost"]["Amount"])
                if cost > 0.01:
                    services.append({
                        "service": service_name,
                        "blended_cost": round(cost, 2),
                    })

            services.sort(key=lambda x: x["blended_cost"], reverse=True)

            total = sum(s["blended_cost"] for s in services)
            return {
                "period": f"{start} to {end}",
                "total_blended_cost": round(total, 2),
                "top_services": services[:10],
            }
        except Exception as exc:
            logger.error("cost_explorer_error", error=str(exc))
            return {"error": str(exc)}


def _estimate_ec2_hourly_cost(instance_type: str) -> float:
    """Rough hourly cost estimate for common instance types (us-east-1 on-demand)."""
    prices = {
        "t3.micro": 0.0104,
        "t3.small": 0.0208,
        "t3.medium": 0.0416,
        "t3.large": 0.0832,
        "t3.xlarge": 0.1664,
        "m5.large": 0.096,
        "m5.xlarge": 0.192,
        "m5.2xlarge": 0.384,
        "r5.large": 0.126,
        "r5.xlarge": 0.252,
        "c5.large": 0.085,
        "c5.xlarge": 0.17,
    }
    return prices.get(instance_type, 0.10)


def _estimate_ebs_monthly_cost(vol_type: str, size_gb: int) -> float:
    """Rough monthly cost for EBS volumes."""
    prices_per_gb = {
        "gp3": 0.08,
        "gp2": 0.10,
        "io1": 0.125,
        "io2": 0.125,
        "st1": 0.045,
        "sc1": 0.015,
        "standard": 0.05,
    }
    return prices_per_gb.get(vol_type, 0.10) * size_gb
