"""Healing Controller configuration."""

from pydantic import Field

from shared.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """Healing Controller specific settings."""

    service_name: str = "healing-controller"
    port: int = Field(8003, alias="PORT")

    # Kafka consumer
    consumer_group_id: str = Field(
        "healing-controller-group", alias="CONSUMER_GROUP_ID"
    )

    # Safety defaults
    max_actions_per_hour: int = Field(10, alias="MAX_ACTIONS_PER_HOUR")
    default_cooldown_seconds: int = Field(600, alias="DEFAULT_COOLDOWN_SECONDS")
    default_blast_radius_pct: int = Field(25, alias="DEFAULT_BLAST_RADIUS_PCT")
    circuit_breaker_threshold: int = Field(3, alias="CIRCUIT_BREAKER_THRESHOLD")
    dry_run: bool = Field(False, alias="DRY_RUN")

    # Kubernetes
    kube_context: str = Field("", alias="KUBE_CONTEXT")
    kube_namespace: str = Field("production", alias="KUBE_NAMESPACE")

    # Rollback
    rollback_health_check_seconds: int = Field(300, alias="ROLLBACK_HEALTH_CHECK_SECONDS")

    # Leader Election (Phase 8)
    leader_election_enabled: bool = Field(True, alias="LEADER_ELECTION_ENABLED")
    leader_lease_name: str = Field(
        "healing-controller-leader", alias="LEADER_LEASE_NAME"
    )
    leader_lease_duration_s: int = Field(15, alias="LEADER_LEASE_DURATION_S")
    leader_renew_deadline_s: int = Field(10, alias="LEADER_RENEW_DEADLINE_S")
    leader_retry_period_s: int = Field(2, alias="LEADER_RETRY_PERIOD_S")

    # Operator (Phase 8)
    operator_enabled: bool = Field(True, alias="OPERATOR_ENABLED")
    max_concurrent_healings: int = Field(5, alias="MAX_CONCURRENT_HEALINGS")
    healing_timeout_s: int = Field(300, alias="HEALING_TIMEOUT_S")

    # Feedback loop (Phase 8)
    feedback_enabled: bool = Field(True, alias="FEEDBACK_ENABLED")
    feedback_observation_window_s: int = Field(120, alias="FEEDBACK_OBSERVATION_WINDOW_S")
    feedback_workers: int = Field(3, alias="FEEDBACK_WORKERS")

    # Webhook (Phase 8)
    webhook_enabled: bool = Field(True, alias="WEBHOOK_ENABLED")


settings = Settings()
