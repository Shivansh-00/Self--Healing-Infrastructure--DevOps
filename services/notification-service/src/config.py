"""Notification Service configuration."""

from pydantic import Field

from shared.config import BaseServiceSettings


class Settings(BaseServiceSettings):
    """Notification Service specific settings."""

    service_name: str = "notification-service"
    port: int = Field(8004, alias="PORT")

    # Kafka consumer
    consumer_group_id: str = Field(
        "notification-service-group", alias="CONSUMER_GROUP_ID"
    )

    # Slack
    slack_webhook_url: str = Field("", alias="SLACK_WEBHOOK_URL")
    slack_channel: str = Field("#infra-alerts", alias="SLACK_CHANNEL")

    # PagerDuty
    pagerduty_routing_key: str = Field("", alias="PAGERDUTY_ROUTING_KEY")
    pagerduty_events_url: str = Field(
        "https://events.pagerduty.com/v2/enqueue",
        alias="PAGERDUTY_EVENTS_URL",
    )

    # Email (SES)
    ses_region: str = Field("us-east-1", alias="SES_REGION")
    ses_sender: str = Field("alerts@selfhealing.io", alias="SES_SENDER")
    ses_recipients: str = Field("oncall@selfhealing.io", alias="SES_RECIPIENTS")

    # Webhook
    webhook_url: str = Field("", alias="WEBHOOK_URL")
    webhook_secret: str = Field("", alias="WEBHOOK_SECRET")

    # Dedup
    dedup_window_seconds: int = Field(300, alias="DEDUP_WINDOW_SECONDS")

    # Batching (for email digests)
    email_batch_interval_seconds: int = Field(3600, alias="EMAIL_BATCH_INTERVAL_SECONDS")

    @property
    def ses_recipient_list(self) -> list[str]:
        return [r.strip() for r in self.ses_recipients.split(",") if r.strip()]


settings = Settings()
