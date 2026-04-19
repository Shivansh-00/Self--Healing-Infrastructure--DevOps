"""Cost Optimizer configuration."""

from pydantic import Field

from shared.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """Cost Optimizer specific settings."""

    service_name: str = "cost-optimizer"
    port: int = Field(8005, alias="PORT")

    # AWS
    aws_region: str = Field("us-east-1", alias="AWS_REGION")

    # Schedule
    cron_schedule: str = Field("0 2 * * *", alias="CRON_SCHEDULE")  # Daily 02:00 UTC

    # Thresholds
    idle_cpu_threshold: float = Field(5.0, alias="IDLE_CPU_THRESHOLD")  # percent
    idle_days: int = Field(7, alias="IDLE_DAYS")
    oversized_rds_cpu_threshold: float = Field(20.0, alias="OVERSIZED_RDS_CPU_THRESHOLD")
    unattached_ebs_days: int = Field(30, alias="UNATTACHED_EBS_DAYS")
    old_snapshot_days: int = Field(90, alias="OLD_SNAPSHOT_DAYS")

    # Dev environment off-hours scaling
    dev_env_tag_key: str = Field("Environment", alias="DEV_ENV_TAG_KEY")
    dev_env_tag_value: str = Field("dev", alias="DEV_ENV_TAG_VALUE")
    offhours_start: int = Field(20, alias="OFFHOURS_START")  # 20:00 UTC
    offhours_end: int = Field(8, alias="OFFHOURS_END")  # 08:00 UTC

    # Prometheus
    prometheus_url: str = Field("http://prometheus.monitoring:9090", alias="PROMETHEUS_URL")

    # Auto-scaler
    autoscaler_enabled: bool = Field(True, alias="AUTOSCALER_ENABLED")
    autoscaler_interval_seconds: int = Field(30, alias="AUTOSCALER_INTERVAL")

    # Capacity planner
    capacity_report_cron: str = Field("0 6 * * 1", alias="CAPACITY_REPORT_CRON")  # Weekly Mon 06:00


settings = Settings()
