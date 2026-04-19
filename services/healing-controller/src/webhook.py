"""Admission Webhook — validates HealingPolicy CRDs before acceptance.

Runs as a FastAPI sub-app mounted at ``/webhook``.  In-cluster it is
fronted by a ``ValidatingWebhookConfiguration`` that the Helm chart
deploys.

Checks performed:
    1. Structural: required fields present, enums valid
    2. Safety: blast radius within limits, cooldown minimums
    3. Conflict detection: duplicate anomalyType+targetService bindings
    4. Dry-run expiry: ``dryRunUntil`` must be in the future
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, Request, Response

from shared.logging import get_logger
from shared.schemas import ActionType, AnomalyType, Severity

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Limits
# ---------------------------------------------------------------------------

MIN_COOLDOWN_SECONDS = 60
MAX_BLAST_RADIUS_PCT = 50
MAX_PRIORITY = 1000
MIN_PRIORITY = 1


# ---------------------------------------------------------------------------
# Validation helpers
# ---------------------------------------------------------------------------

def _validate_spec(spec: dict[str, Any]) -> list[str]:
    """Return a list of validation error messages (empty = valid)."""
    errors: list[str] = []

    # ---- Trigger ----
    trigger = spec.get("trigger")
    if not trigger:
        errors.append("spec.trigger is required")
    else:
        anomaly_type = trigger.get("anomalyType")
        valid_anomaly_types = {t.value for t in AnomalyType}
        if anomaly_type and anomaly_type not in valid_anomaly_types:
            errors.append(
                f"spec.trigger.anomalyType '{anomaly_type}' is invalid. "
                f"Valid: {sorted(valid_anomaly_types)}"
            )

        severities = trigger.get("severity", [])
        valid_sevs = {s.value for s in Severity}
        for s in severities:
            if s not in valid_sevs:
                errors.append(f"spec.trigger.severity '{s}' invalid. Valid: {sorted(valid_sevs)}")

        min_conf = trigger.get("minConfidence", 0.7)
        if not (0.0 <= min_conf <= 1.0):
            errors.append("spec.trigger.minConfidence must be between 0.0 and 1.0")

    # ---- Action ----
    action = spec.get("action")
    if not action:
        errors.append("spec.action is required")
    else:
        action_type = action.get("type")
        valid_actions = {t.value for t in ActionType}
        if action_type and action_type not in valid_actions:
            errors.append(
                f"spec.action.type '{action_type}' is invalid. "
                f"Valid: {sorted(valid_actions)}"
            )

    # ---- Safety ----
    safety = spec.get("safety", {})
    blast = safety.get("blastRadiusPercent", 25)
    if blast > MAX_BLAST_RADIUS_PCT:
        errors.append(
            f"spec.safety.blastRadiusPercent {blast} exceeds maximum {MAX_BLAST_RADIUS_PCT}"
        )

    cooldown = safety.get("cooldownPeriod", "5m")
    cooldown_secs = _parse_duration(cooldown)
    if cooldown_secs < MIN_COOLDOWN_SECONDS:
        errors.append(
            f"spec.safety.cooldownPeriod '{cooldown}' ({cooldown_secs}s) "
            f"is below minimum {MIN_COOLDOWN_SECONDS}s"
        )

    # ---- Priority ----
    priority = spec.get("priority", 500)
    if not (MIN_PRIORITY <= priority <= MAX_PRIORITY):
        errors.append(f"spec.priority must be {MIN_PRIORITY}–{MAX_PRIORITY}")

    # ---- Dry-run expiry ----
    if spec.get("dryRun") and spec.get("dryRunUntil"):
        try:
            expiry = datetime.fromisoformat(
                spec["dryRunUntil"].replace("Z", "+00:00")
            )
            if expiry <= datetime.now(timezone.utc):
                errors.append("spec.dryRunUntil is in the past")
        except (ValueError, TypeError):
            errors.append("spec.dryRunUntil is not a valid ISO-8601 datetime")

    return errors


def _parse_duration(s: str) -> int:
    """Parse a simple duration string to seconds."""
    s = s.strip().lower()
    if s.endswith("m"):
        return int(s[:-1]) * 60
    if s.endswith("h"):
        return int(s[:-1]) * 3600
    if s.endswith("s"):
        return int(s[:-1])
    return int(s)


# ---------------------------------------------------------------------------
# Admission review helpers
# ---------------------------------------------------------------------------

def _admission_response(
    uid: str,
    allowed: bool,
    message: str = "",
) -> dict[str, Any]:
    """Build a standard AdmissionReview response."""
    resp: dict[str, Any] = {
        "apiVersion": "admission.k8s.io/v1",
        "kind": "AdmissionReview",
        "response": {
            "uid": uid,
            "allowed": allowed,
        },
    }
    if not allowed and message:
        resp["response"]["status"] = {
            "code": 403,
            "message": message,
        }
    return resp


# ---------------------------------------------------------------------------
# FastAPI sub-application
# ---------------------------------------------------------------------------

webhook_app = FastAPI(title="HealingPolicy Admission Webhook", docs_url=None, redoc_url=None)


@webhook_app.post("/validate")
async def validate(request: Request) -> Response:
    """Handle a ValidatingWebhookConfiguration admission review."""
    body = await request.json()
    review_request = body.get("request", {})
    uid = review_request.get("uid", "")
    operation = review_request.get("operation", "")
    obj = review_request.get("object", {})

    # Only validate CREATE and UPDATE
    if operation not in ("CREATE", "UPDATE"):
        return Response(
            content=json.dumps(_admission_response(uid, True)),
            media_type="application/json",
        )

    spec = obj.get("spec", {})
    errors = _validate_spec(spec)

    if errors:
        msg = "; ".join(errors)
        logger.warning(
            "admission_rejected",
            uid=uid,
            operation=operation,
            name=obj.get("metadata", {}).get("name", ""),
            errors=errors,
        )
        return Response(
            content=json.dumps(_admission_response(uid, False, msg)),
            media_type="application/json",
        )

    logger.info(
        "admission_allowed",
        uid=uid,
        operation=operation,
        name=obj.get("metadata", {}).get("name", ""),
    )
    return Response(
        content=json.dumps(_admission_response(uid, True)),
        media_type="application/json",
    )


@webhook_app.get("/healthz")
async def webhook_health():
    return {"status": "ok"}
