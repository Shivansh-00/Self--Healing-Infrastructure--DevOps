"""Notification channels — Slack, PagerDuty, Email (SES), Webhook."""

from __future__ import annotations

import hashlib
import hmac
import json
from abc import ABC, abstractmethod
from typing import Any

import boto3
import httpx

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)


class NotificationChannel(ABC):
    """Base class for notification channels."""

    name: str

    @abstractmethod
    async def send(self, payload: dict[str, Any]) -> bool:
        """Send a notification. Returns True on success."""


class SlackChannel(NotificationChannel):
    name = "slack"

    async def send(self, payload: dict[str, Any]) -> bool:
        if not settings.slack_webhook_url:
            logger.warning("slack_webhook_not_configured")
            return False

        severity = payload.get("severity", "info")
        color_map = {"critical": "#FF0000", "warning": "#FFA500", "info": "#36A64F"}

        message = {
            "channel": settings.slack_channel,
            "attachments": [
                {
                    "color": color_map.get(severity, "#808080"),
                    "title": f":rotating_light: {payload.get('title', 'Infrastructure Alert')}",
                    "text": payload.get("message", ""),
                    "fields": [
                        {"title": "Severity", "value": severity.upper(), "short": True},
                        {"title": "Service", "value": payload.get("service", "N/A"), "short": True},
                        {"title": "Anomaly", "value": payload.get("anomaly_type", "N/A"), "short": True},
                        {"title": "Confidence", "value": f"{payload.get('confidence', 0):.1%}", "short": True},
                    ],
                    "footer": "Self-Healing Infrastructure",
                    "ts": payload.get("timestamp", ""),
                }
            ],
        }

        try:
            async with httpx.AsyncClient(timeout=10) as client:
                resp = await client.post(settings.slack_webhook_url, json=message)
                resp.raise_for_status()
                logger.info("slack_notification_sent", severity=severity)
                return True
        except httpx.HTTPError as exc:
            logger.error("slack_send_failed", error=str(exc))
            return False


class PagerDutyChannel(NotificationChannel):
    name = "pagerduty"

    async def send(self, payload: dict[str, Any]) -> bool:
        if not settings.pagerduty_routing_key:
            logger.warning("pagerduty_routing_key_not_configured")
            return False

        severity = payload.get("severity", "info")
        pd_severity_map = {
            "critical": "critical",
            "warning": "warning",
            "info": "info",
        }

        event = {
            "routing_key": settings.pagerduty_routing_key,
            "event_action": "trigger",
            "dedup_key": payload.get("dedup_key", ""),
            "payload": {
                "summary": payload.get("title", "Infrastructure Alert"),
                "source": payload.get("service", "self-healing-infra"),
                "severity": pd_severity_map.get(severity, "info"),
                "custom_details": {
                    "anomaly_type": payload.get("anomaly_type"),
                    "confidence": payload.get("confidence"),
                    "current_value": payload.get("current_value"),
                    "message": payload.get("message"),
                },
            },
        }

        try:
            async with httpx.AsyncClient(timeout=10) as client:
                resp = await client.post(settings.pagerduty_events_url, json=event)
                resp.raise_for_status()
                logger.info("pagerduty_notification_sent", severity=severity)
                return True
        except httpx.HTTPError as exc:
            logger.error("pagerduty_send_failed", error=str(exc))
            return False


class EmailChannel(NotificationChannel):
    name = "email"

    async def send(self, payload: dict[str, Any]) -> bool:
        recipients = settings.ses_recipient_list
        if not recipients:
            logger.warning("no_email_recipients_configured")
            return False

        subject = f"[{payload.get('severity', 'INFO').upper()}] {payload.get('title', 'Alert')}"
        body_html = self._render_html(payload)

        try:
            ses = boto3.client("ses", region_name=settings.ses_region)
            ses.send_email(
                Source=settings.ses_sender,
                Destination={"ToAddresses": recipients},
                Message={
                    "Subject": {"Data": subject, "Charset": "UTF-8"},
                    "Body": {
                        "Html": {"Data": body_html, "Charset": "UTF-8"},
                    },
                },
            )
            logger.info("email_notification_sent", recipients=len(recipients))
            return True
        except Exception as exc:
            logger.error("email_send_failed", error=str(exc))
            return False

    def _render_html(self, payload: dict[str, Any]) -> str:
        severity = payload.get("severity", "info")
        color = {"critical": "#dc3545", "warning": "#ffc107", "info": "#17a2b8"}.get(
            severity, "#6c757d"
        )
        return f"""
        <html>
        <body style="font-family: Arial, sans-serif;">
        <div style="border-left: 4px solid {color}; padding: 12px; margin: 8px 0;">
            <h2 style="color: {color};">{payload.get('title', 'Alert')}</h2>
            <p><strong>Severity:</strong> {severity.upper()}</p>
            <p><strong>Service:</strong> {payload.get('service', 'N/A')}</p>
            <p><strong>Anomaly Type:</strong> {payload.get('anomaly_type', 'N/A')}</p>
            <p><strong>Confidence:</strong> {payload.get('confidence', 0):.1%}</p>
            <p>{payload.get('message', '')}</p>
        </div>
        </body>
        </html>
        """


class WebhookChannel(NotificationChannel):
    name = "webhook"

    async def send(self, payload: dict[str, Any]) -> bool:
        if not settings.webhook_url:
            logger.warning("webhook_url_not_configured")
            return False

        headers: dict[str, str] = {"Content-Type": "application/json"}
        if settings.webhook_secret:
            body_bytes = json.dumps(payload, sort_keys=True).encode()
            signature = hmac.new(
                settings.webhook_secret.encode(), body_bytes, hashlib.sha256
            ).hexdigest()
            headers["X-Signature-256"] = f"sha256={signature}"

        try:
            async with httpx.AsyncClient(timeout=10) as client:
                resp = await client.post(settings.webhook_url, json=payload, headers=headers)
                resp.raise_for_status()
                logger.info("webhook_notification_sent")
                return True
        except httpx.HTTPError as exc:
            logger.error("webhook_send_failed", error=str(exc))
            return False


# Channel registry
CHANNELS: dict[str, NotificationChannel] = {
    "slack": SlackChannel(),
    "pagerduty": PagerDutyChannel(),
    "email": EmailChannel(),
    "webhook": WebhookChannel(),
}
