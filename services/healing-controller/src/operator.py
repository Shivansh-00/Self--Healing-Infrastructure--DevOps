"""Kopf-based Kubernetes Operator for HealingPolicy CRDs.

Watches HealingPolicy custom resources in the cluster and synchronizes
them with the in-memory PolicyEngine.  Provides:
    - Lifecycle handlers (create / update / delete)
    - Periodic reconciliation timer
    - Dry-run expiry check
    - CRD status patching
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any

import kopf
import kubernetes_asyncio as k8s

from shared.logging import get_logger

from .crd import (
    CRD_GROUP,
    CRD_PLURAL,
    CRD_VERSION,
    HealingPolicyCRD,
    HealingPolicyStatus,
    PolicyPhase,
)
from .policies import PolicyEngine
from .safety import SafetyEngine

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Shared state (set by ``start_operator`` before kopf loop)
# ---------------------------------------------------------------------------

_operator_state: dict[str, Any] = {}


def set_operator_state(
    *,
    policy_engine: PolicyEngine,
    safety_engine: SafetyEngine,
    kube_namespace: str = "production",
) -> None:
    """Inject shared runtime instances — called once at startup."""
    _operator_state["policy_engine"] = policy_engine
    _operator_state["safety_engine"] = safety_engine
    _operator_state["namespace"] = kube_namespace


def _engine() -> PolicyEngine:
    return _operator_state["policy_engine"]


def _safety() -> SafetyEngine:
    return _operator_state["safety_engine"]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

async def _patch_status(
    name: str,
    namespace: str,
    status: HealingPolicyStatus,
) -> None:
    """Patch the /status sub-resource of a HealingPolicy."""
    try:
        async with k8s.client.ApiClient() as api:
            crd_api = k8s.client.CustomObjectsApi(api)
            body = {
                "status": {
                    "phase": status.phase.value,
                    "lastEvaluated": (
                        status.last_evaluated.isoformat()
                        if status.last_evaluated
                        else None
                    ),
                    "lastTriggered": (
                        status.last_triggered.isoformat()
                        if status.last_triggered
                        else None
                    ),
                    "totalExecutions": status.total_executions,
                    "successCount": status.success_count,
                    "failureCount": status.failure_count,
                    "circuitBreakerOpen": status.circuit_breaker_open,
                    "message": status.message,
                    "observedGeneration": status.observed_generation,
                }
            }
            await crd_api.patch_namespaced_custom_object_status(
                group=CRD_GROUP,
                version=CRD_VERSION,
                namespace=namespace,
                plural=CRD_PLURAL,
                name=name,
                body=body,
            )
    except Exception as exc:
        logger.warning("status_patch_failed", name=name, error=str(exc))


def _build_crd(body: kopf.Body, meta: kopf.Meta) -> HealingPolicyCRD:
    """Build a typed ``HealingPolicyCRD`` from kopf handler arguments."""
    return HealingPolicyCRD.from_k8s_object(dict(body))


def _determine_phase(spec_dict: dict[str, Any]) -> PolicyPhase:
    """Determine the correct status phase from the spec."""
    if not spec_dict.get("enabled", True):
        return PolicyPhase.DISABLED
    if spec_dict.get("dryRun", False):
        dry_until = spec_dict.get("dryRunUntil")
        if dry_until:
            try:
                expiry = datetime.fromisoformat(dry_until.replace("Z", "+00:00"))
                if datetime.now(timezone.utc) < expiry:
                    return PolicyPhase.DRY_RUN
            except (ValueError, TypeError):
                return PolicyPhase.DRY_RUN
        else:
            return PolicyPhase.DRY_RUN
    return PolicyPhase.ACTIVE


# ---------------------------------------------------------------------------
# Lifecycle handlers
# ---------------------------------------------------------------------------

@kopf.on.create(CRD_GROUP, CRD_VERSION, CRD_PLURAL)
async def on_create(body: kopf.Body, meta: kopf.Meta, spec: kopf.Spec, **_: Any) -> dict[str, str]:
    """Handle creation of a new HealingPolicy."""
    name = meta.get("name", "")
    namespace = meta.get("namespace", "default")
    generation = meta.get("generation", 1)

    logger.info("healing_policy_created", name=name, namespace=namespace)

    try:
        crd = _build_crd(body, meta)
        policy_dict = crd.to_policy_engine_dict()

        # Add to in-memory engine
        _engine().add_policy(policy_dict)

        phase = _determine_phase(dict(spec))
        status = HealingPolicyStatus(
            phase=phase,
            last_evaluated=datetime.now(timezone.utc),
            message=f"Policy synced — phase={phase.value}",
            observed_generation=generation,
        )

        await _patch_status(name, namespace, status)

        return {"message": f"Policy {name} synced as {phase.value}"}

    except Exception as exc:
        logger.error("create_handler_failed", name=name, error=str(exc))
        status = HealingPolicyStatus(
            phase=PolicyPhase.ERROR,
            message=f"Failed to sync: {exc}",
            observed_generation=generation,
        )
        await _patch_status(name, namespace, status)
        raise kopf.TemporaryError(f"Policy sync failed: {exc}", delay=30)


@kopf.on.update(CRD_GROUP, CRD_VERSION, CRD_PLURAL)
async def on_update(body: kopf.Body, meta: kopf.Meta, spec: kopf.Spec, **_: Any) -> dict[str, str]:
    """Handle updates to an existing HealingPolicy."""
    name = meta.get("name", "")
    namespace = meta.get("namespace", "default")
    generation = meta.get("generation", 1)

    logger.info("healing_policy_updated", name=name, namespace=namespace)

    try:
        # Remove old version, add updated one
        _engine().remove_policy(name)

        crd = _build_crd(body, meta)
        policy_dict = crd.to_policy_engine_dict()
        _engine().add_policy(policy_dict)

        phase = _determine_phase(dict(spec))
        status = HealingPolicyStatus(
            phase=phase,
            last_evaluated=datetime.now(timezone.utc),
            message=f"Policy re-synced — phase={phase.value}",
            observed_generation=generation,
        )
        await _patch_status(name, namespace, status)

        return {"message": f"Policy {name} re-synced as {phase.value}"}

    except Exception as exc:
        logger.error("update_handler_failed", name=name, error=str(exc))
        status = HealingPolicyStatus(
            phase=PolicyPhase.ERROR,
            message=f"Re-sync failed: {exc}",
            observed_generation=generation,
        )
        await _patch_status(name, namespace, status)
        raise kopf.TemporaryError(f"Policy re-sync failed: {exc}", delay=30)


@kopf.on.delete(CRD_GROUP, CRD_VERSION, CRD_PLURAL)
async def on_delete(meta: kopf.Meta, **_: Any) -> dict[str, str]:
    """Handle deletion of a HealingPolicy."""
    name = meta.get("name", "")
    logger.info("healing_policy_deleted", name=name)
    _engine().remove_policy(name)
    return {"message": f"Policy {name} removed"}


# ---------------------------------------------------------------------------
# Periodic reconciliation
# ---------------------------------------------------------------------------

@kopf.timer(CRD_GROUP, CRD_VERSION, CRD_PLURAL, interval=60, sharp=True)
async def reconcile(body: kopf.Body, meta: kopf.Meta, spec: kopf.Spec, **_: Any) -> None:
    """Periodic reconciliation — re-sync policy state and handle dry-run expiry."""
    name = meta.get("name", "")
    namespace = meta.get("namespace", "default")
    generation = meta.get("generation", 1)

    current_phase = _determine_phase(dict(spec))
    existing_status = body.get("status", {})
    old_phase = existing_status.get("phase", "Pending")

    # Check dry-run expiry
    if old_phase == PolicyPhase.DRY_RUN.value and current_phase == PolicyPhase.ACTIVE:
        logger.info("dry_run_expired", name=name, action="promoting to Active")
        # Re-add with dryRun=False
        _engine().remove_policy(name)
        crd = _build_crd(body, meta)
        policy_dict = crd.to_policy_engine_dict()
        _engine().add_policy(policy_dict)

    status = HealingPolicyStatus(
        phase=current_phase,
        last_evaluated=datetime.now(timezone.utc),
        last_triggered=(
            datetime.fromisoformat(existing_status["lastTriggered"])
            if existing_status.get("lastTriggered")
            else None
        ),
        total_executions=existing_status.get("totalExecutions", 0),
        success_count=existing_status.get("successCount", 0),
        failure_count=existing_status.get("failureCount", 0),
        circuit_breaker_open=existing_status.get("circuitBreakerOpen", False),
        message=f"Reconciled — phase={current_phase.value}",
        observed_generation=generation,
    )

    await _patch_status(name, namespace, status)


# ---------------------------------------------------------------------------
# Operator lifecycle
# ---------------------------------------------------------------------------

async def start_operator(
    *,
    policy_engine: PolicyEngine,
    safety_engine: SafetyEngine,
    kube_namespace: str = "production",
    stop_event: asyncio.Event | None = None,
) -> None:
    """Start the kopf operator in an asyncio-friendly manner.

    Designed to be launched as an ``asyncio.create_task`` from the
    FastAPI lifespan.
    """
    set_operator_state(
        policy_engine=policy_engine,
        safety_engine=safety_engine,
        kube_namespace=kube_namespace,
    )

    _stop = stop_event or asyncio.Event()

    logger.info("operator_starting", namespace=kube_namespace)

    # Run kopf embedded — integrates with the current asyncio loop
    await kopf.operator(
        clusterwide=False,
        namespace=kube_namespace,
        stop_flag=_stop,
        liveness_endpoint=None,  # the FastAPI app owns /healthz
    )

    logger.info("operator_stopped")
