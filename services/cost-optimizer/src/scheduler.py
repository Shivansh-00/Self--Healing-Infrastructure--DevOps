"""Dev environment off-hours scaling — scale dev to zero on nights/weekends."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import boto3

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)


class DevScheduler:
    """Manages dev environment scaling for off-hours cost savings."""

    def __init__(self):
        self.autoscaling = boto3.client("autoscaling", region_name=settings.aws_region)
        self.ec2 = boto3.client("ec2", region_name=settings.aws_region)

    def is_off_hours(self) -> bool:
        """Check if current time is within off-hours window."""
        now = datetime.now(timezone.utc)
        hour = now.hour
        weekday = now.weekday()  # 0=Monday, 6=Sunday

        # Weekends
        if weekday >= 5:
            return True

        # Weekday evenings/nights (20:00 - 08:00 UTC)
        if settings.offhours_start > settings.offhours_end:
            return hour >= settings.offhours_start or hour < settings.offhours_end
        return settings.offhours_start <= hour < settings.offhours_end

    def get_dev_asgs(self) -> list[dict[str, Any]]:
        """Find Auto Scaling Groups tagged as dev environment."""
        dev_asgs = []
        paginator = self.autoscaling.get_paginator("describe_auto_scaling_groups")

        for page in paginator.paginate():
            for asg in page["AutoScalingGroups"]:
                tags = {t["Key"]: t["Value"] for t in asg.get("Tags", [])}
                if tags.get(settings.dev_env_tag_key) == settings.dev_env_tag_value:
                    dev_asgs.append({
                        "name": asg["AutoScalingGroupName"],
                        "min_size": asg["MinSize"],
                        "max_size": asg["MaxSize"],
                        "desired": asg["DesiredCapacity"],
                        "tags": tags,
                    })

        return dev_asgs

    def scale_to_zero(self, asg_name: str) -> dict[str, Any]:
        """Scale an ASG to zero instances."""
        try:
            # Store original settings as tags for restoration
            asg_info = self.autoscaling.describe_auto_scaling_groups(
                AutoScalingGroupNames=[asg_name]
            )
            if not asg_info["AutoScalingGroups"]:
                return {"error": f"ASG {asg_name} not found"}

            current = asg_info["AutoScalingGroups"][0]
            original_min = current["MinSize"]
            original_desired = current["DesiredCapacity"]

            # Tag with original values for restoration
            self.autoscaling.create_or_update_tags(
                Tags=[
                    {
                        "ResourceId": asg_name,
                        "ResourceType": "auto-scaling-group",
                        "Key": "healing:original-min",
                        "Value": str(original_min),
                        "PropagateAtLaunch": False,
                    },
                    {
                        "ResourceId": asg_name,
                        "ResourceType": "auto-scaling-group",
                        "Key": "healing:original-desired",
                        "Value": str(original_desired),
                        "PropagateAtLaunch": False,
                    },
                ]
            )

            self.autoscaling.update_auto_scaling_group(
                AutoScalingGroupName=asg_name,
                MinSize=0,
                DesiredCapacity=0,
            )

            logger.info(
                "dev_asg_scaled_to_zero",
                asg=asg_name,
                original_min=original_min,
                original_desired=original_desired,
            )
            return {
                "asg": asg_name,
                "action": "scaled_to_zero",
                "original_min": original_min,
                "original_desired": original_desired,
            }
        except Exception as exc:
            logger.error("scale_to_zero_failed", asg=asg_name, error=str(exc))
            return {"error": str(exc)}

    def restore_scale(self, asg_name: str) -> dict[str, Any]:
        """Restore an ASG to its original capacity from tags."""
        try:
            asg_info = self.autoscaling.describe_auto_scaling_groups(
                AutoScalingGroupNames=[asg_name]
            )
            if not asg_info["AutoScalingGroups"]:
                return {"error": f"ASG {asg_name} not found"}

            tags = {
                t["Key"]: t["Value"]
                for t in asg_info["AutoScalingGroups"][0].get("Tags", [])
            }
            original_min = int(tags.get("healing:original-min", "1"))
            original_desired = int(tags.get("healing:original-desired", "1"))

            self.autoscaling.update_auto_scaling_group(
                AutoScalingGroupName=asg_name,
                MinSize=original_min,
                DesiredCapacity=original_desired,
            )

            logger.info(
                "dev_asg_restored",
                asg=asg_name,
                min=original_min,
                desired=original_desired,
            )
            return {
                "asg": asg_name,
                "action": "restored",
                "min": original_min,
                "desired": original_desired,
            }
        except Exception as exc:
            logger.error("restore_scale_failed", asg=asg_name, error=str(exc))
            return {"error": str(exc)}

    def enforce_schedule(self) -> list[dict[str, Any]]:
        """Apply the current schedule — scale down or restore dev ASGs."""
        dev_asgs = self.get_dev_asgs()
        off_hours = self.is_off_hours()
        results = []

        for asg in dev_asgs:
            name = asg["name"]
            if off_hours and asg["desired"] > 0:
                result = self.scale_to_zero(name)
                results.append(result)
            elif not off_hours and asg["desired"] == 0:
                result = self.restore_scale(name)
                results.append(result)

        logger.info(
            "dev_schedule_enforced",
            off_hours=off_hours,
            actions=len(results),
        )
        return results
