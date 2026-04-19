"""Healing Controller — FastAPI app with Kafka consumer, K8s operator,
leader election, feedback loop, and admission webhook.

Phase 8: Automation Engine (Self-Healing) — adds CRD-driven policies via
a kopf operator, Lease-based leader election, post-action feedback loop
with ML retraining signals, and an admission webhook for policy validation.
"""

from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

import kubernetes_asyncio as k8s
from fastapi import FastAPI, HTTPException, Query
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app

from shared.database import DatabaseManager
from shared.health import register_health_check, router as health_router
from shared.kafka_utils import create_consumer, create_producer, publish_event
from shared.logging import get_logger, setup_logging
from shared.middleware import RequestIdMiddleware, TimingMiddleware
from shared.schemas import ActionStatus, ActionType, AnomalyEvent

from .actions import ACTIONS, get_action_plugin
from .audit import AuditRepository
from .config import settings
from .executor import HealingExecutor
from .feedback import FeedbackLoop, FeedbackRequest
from .health_verifier import HealthVerifier
from .leader import LeaderElection
from .operator import start_operator, set_operator_state
from .policies import DEFAULT_POLICIES, PolicyEngine
from .rollback import RollbackOrchestrator
from .runbook import DEFAULT_RUNBOOKS, RunbookEngine
from .safety import SafetyEngine
from .webhook import webhook_app

logger = get_logger(__name__)

# Prometheus metrics
ACTIONS_EXECUTED = Counter(
    "healing_actions_total",
    "Total healing actions executed",
    ["action_type", "status"],
)
ACTION_DURATION = Histogram(
    "healing_action_duration_seconds",
    "Time spent executing a healing action",
    ["action_type"],
)
CIRCUIT_BREAKERS_OPEN = Gauge(
    "healing_circuit_breakers_open",
    "Number of open circuit breakers",
)
RUNBOOK_EXECUTIONS = Counter(
    "healing_runbook_executions_total",
    "Total runbook executions",
    ["runbook_name", "status"],
)
ROLLBACK_EVENTS = Counter(
    "healing_rollback_events_total",
    "Total rollback events",
    ["strategy", "result"],
)
FEEDBACK_OUTCOMES = Counter(
    "healing_feedback_outcomes_total",
    "Post-action feedback outcomes",
    ["outcome"],
)
LEADER_STATUS = Gauge(
    "healing_leader_status",
    "1 if this instance is the leader, 0 otherwise",
)
OPERATOR_POLICIES_SYNCED = Gauge(
    "healing_operator_policies_synced",
    "Number of CRD-sourced policies currently synced",
)


async def _process_anomaly(
    event: AnomalyEvent,
    policy_engine: PolicyEngine,
    safety_engine: SafetyEngine,
    k8s_client: k8s.client.ApiClient,
    producer,
    runbook_engine: RunbookEngine,
    executor: HealingExecutor,
    audit_repo: AuditRepository | None = None,
    feedback_loop: FeedbackLoop | None = None,
) -> None:
    """Core orchestration: match policy → safety check → runbook OR single action → publish."""
    policy = policy_engine.match(event)
    if policy is None:
        logger.debug("no_policy_matched", anomaly_type=event.anomaly_type.value)
        return

    action_cfg = policy.get("action", {})
    action_type_str = action_cfg.get("type")
    try:
        action_type = ActionType(action_type_str)
    except ValueError:
        logger.error("unknown_action_type", type=action_type_str)
        return

    # Handle notify type separately — just publish to notifications topic
    if action_type == ActionType.NOTIFY:
        await publish_event(
            producer,
            settings.kafka_topic_notifications,
            {
                "anomaly_event": event.model_dump(mode="json"),
                "policy_name": policy.get("name"),
                "action": "notify",
            },
            key=f"notify:{event.target_service}",
        )
        ACTIONS_EXECUTED.labels(action_type="notify", status="success").inc()
        return

    action_key = f"{action_type.value}:{event.target_service}"

    # Safety check
    allowed, reason = safety_engine.check(action_key, policy.get("safety"))
    if not allowed:
        logger.warning(
            "action_blocked_by_safety",
            action_key=action_key,
            reason=reason,
            policy=policy.get("name"),
        )
        ACTIONS_EXECUTED.labels(action_type=action_type.value, status="blocked").inc()
        await _publish_action_result(
            producer, event, policy, action_type, ActionStatus.FAILED, reason, 0
        )
        return

    policy_name = policy.get("name", "")
    session_id = str(uuid4())

    # Attempt multi-step runbook first; fall back to single action
    runbook = runbook_engine.get_runbook(policy_name)
    if runbook is not None:
        start = time.monotonic()
        rb_result = await runbook_engine.execute(
            policy_name=policy_name,
            target=event.target_service,
            namespace=event.target_namespace,
            context={
                "anomaly_event_id": str(event.event_id),
                "session_id": session_id,
            },
            k8s_client=k8s_client,
        )
        duration_ms = (time.monotonic() - start) * 1000
        status_str = rb_result.overall_status.value if hasattr(rb_result.overall_status, "value") else str(rb_result.overall_status)

        RUNBOOK_EXECUTIONS.labels(
            runbook_name=rb_result.runbook_name, status=status_str,
        ).inc()

        # Map step status to action status for publishing
        final_action_status = (
            ActionStatus.SUCCESS if status_str == "success" else ActionStatus.FAILED
        )

        await _publish_action_result(
            producer, event, policy, action_type, final_action_status,
            f"Runbook '{rb_result.runbook_name}' completed: {status_str}",
            duration_ms,
        )

        if final_action_status == ActionStatus.SUCCESS:
            safety_engine.record_success(action_key)
        else:
            safety_engine.record_failure(action_key)

        # Persist runbook execution to audit
        if audit_repo:
            try:
                await audit_repo.record_runbook_execution(
                    run_id=session_id,
                    runbook_name=rb_result.runbook_name,
                    policy_name=policy_name,
                    target=event.target_service,
                    namespace=event.target_namespace,
                    overall_status=status_str,
                    steps=[
                        {"name": s.step_name, "status": s.status.value if hasattr(s.status, "value") else str(s.status), "message": s.message}
                        for s in rb_result.steps
                    ],
                    rollback_performed=rb_result.rollback_performed if hasattr(rb_result, "rollback_performed") else False,
                    duration_ms=duration_ms,
                )
            except Exception:
                logger.warning("audit_runbook_record_failed", runbook=rb_result.runbook_name)

        logger.info(
            "runbook_executed",
            runbook=rb_result.runbook_name,
            target=event.target_service,
            status=status_str,
            duration_ms=round(duration_ms, 2),
            steps=len(rb_result.steps),
        )

        # Submit for feedback verification
        if feedback_loop:
            await feedback_loop.submit(FeedbackRequest(
                action_id=session_id,
                policy_name=policy_name,
                action_type=action_type.value,
                target=event.target_service,
                namespace=event.target_namespace,
                action_status=final_action_status.value,
            ))

        return

    # Single-action fallback via enhanced executor
    params = dict(action_cfg.get("params", {}))
    result = await executor.execute(
        action_type=action_type.value,
        target=event.target_service,
        namespace=event.target_namespace,
        params=params,
        k8s_client=k8s_client,
        session_id=session_id,
        policy_name=policy_name,
        anomaly_event_id=str(event.event_id),
    )

    if result.success:
        safety_engine.record_success(action_key)
    else:
        safety_engine.record_failure(action_key)

    ACTIONS_EXECUTED.labels(action_type=action_type.value, status=result.final_status).inc()
    ACTION_DURATION.labels(action_type=action_type.value).observe(result.total_duration_ms / 1000)

    await _publish_action_result(
        producer, event, policy, action_type,
        ActionStatus(result.final_status) if result.final_status in {s.value for s in ActionStatus} else ActionStatus.FAILED,
        result.final_message, result.total_duration_ms,
    )

    logger.info(
        "action_executed",
        action_type=action_type.value,
        target=event.target_service,
        status=result.final_status,
        duration_ms=round(result.total_duration_ms, 2),
        policy=policy_name,
        attempts=len(result.attempts),
    )

    # Submit for feedback verification
    if feedback_loop:
        await feedback_loop.submit(FeedbackRequest(
            action_id=session_id,
            policy_name=policy_name,
            action_type=action_type.value,
            target=event.target_service,
            namespace=event.target_namespace,
            action_status=result.final_status,
        ))


async def _publish_action_result(
    producer,
    event: AnomalyEvent,
    policy: dict,
    action_type: ActionType,
    status: ActionStatus,
    message: str,
    duration_ms: float,
) -> None:
    """Publish action result to Kafka."""
    result = {
        "action_id": str(uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "anomaly_event_id": str(event.event_id),
        "policy_name": policy.get("name"),
        "action_type": action_type.value,
        "target": event.target_service,
        "namespace": event.target_namespace,
        "status": status.value,
        "result_message": message,
        "duration_ms": round(duration_ms, 2),
        "executed_by": "healing-controller",
    }
    await publish_event(
        producer,
        settings.kafka_topic_actions,
        result,
        key=f"{action_type.value}:{event.target_service}",
    )


async def _consume_loop(application: FastAPI) -> None:
    """Background loop: consume anomaly events and orchestrate healing."""
    consumer = await create_consumer(
        settings,
        topic=settings.kafka_topic_anomalies,
        group_id=settings.consumer_group_id,
    )
    try:
        async for msg in consumer:
            try:
                data = msg.value
                event = AnomalyEvent(**data)
                await _process_anomaly(
                    event,
                    application.state.policy_engine,
                    application.state.safety_engine,
                    application.state.k8s_client,
                    application.state.kafka_producer,
                    application.state.runbook_engine,
                    application.state.executor,
                    audit_repo=getattr(application.state, "audit_repo", None),
                    feedback_loop=getattr(application.state, "feedback_loop", None),
                )
                await consumer.commit()
            except Exception as exc:
                logger.error(
                    "anomaly_processing_error",
                    error=str(exc),
                    offset=msg.offset,
                )
    finally:
        await consumer.stop()


@asynccontextmanager
async def lifespan(application: FastAPI):
    """Manage startup and shutdown — Phase 8: leader election, operator, feedback."""
    setup_logging(settings.service_name, settings.log_level)
    logger.info(
        "starting_healing_controller",
        environment=settings.environment,
        dry_run=settings.dry_run,
        leader_election=settings.leader_election_enabled,
        operator=settings.operator_enabled,
        feedback=settings.feedback_enabled,
    )

    # Kubernetes client
    try:
        k8s.config.load_incluster_config()
    except k8s.config.ConfigException:
        await k8s.config.load_kube_config(context=settings.kube_context or None)
    k8s_client = k8s.client.ApiClient()
    application.state.k8s_client = k8s_client

    # Kafka
    producer = await create_producer(settings)
    application.state.kafka_producer = producer

    # Database & Audit
    db = DatabaseManager(settings)
    await db.init_db()
    application.state.db = db
    audit_repo = AuditRepository(db.session)
    application.state.audit_repo = audit_repo

    # Engines
    policy_engine = PolicyEngine()
    policy_engine.load_policies(DEFAULT_POLICIES)
    application.state.policy_engine = policy_engine

    safety_engine = SafetyEngine()
    application.state.safety_engine = safety_engine

    health_verifier = HealthVerifier()
    application.state.health_verifier = health_verifier

    rollback_orch = RollbackOrchestrator()
    application.state.rollback_orchestrator = rollback_orch

    # Build action registry (string-keyed for executor)
    action_registry: dict[str, Any] = {}
    for at, plugin in ACTIONS.items():
        action_registry[at.value] = plugin
    application.state.action_registry = action_registry

    executor = HealingExecutor(
        action_registry=action_registry,
        audit_repo=audit_repo,
        rollback_orchestrator=rollback_orch,
    )
    application.state.executor = executor

    runbook_engine = RunbookEngine(
        action_executor=executor,
        health_verifier=health_verifier,
    )
    application.state.runbook_engine = runbook_engine

    # --- Phase 8: Feedback loop ---
    feedback_loop: FeedbackLoop | None = None
    if settings.feedback_enabled:
        feedback_loop = FeedbackLoop(
            health_verifier=health_verifier,
            kafka_producer=producer,
            default_observation_window_s=settings.feedback_observation_window_s,
        )
        await feedback_loop.start(num_workers=settings.feedback_workers)
        application.state.feedback_loop = feedback_loop
        logger.info("feedback_loop_initialized", workers=settings.feedback_workers)

    # Background tasks to manage
    background_tasks: list[asyncio.Task[Any]] = []
    operator_stop = asyncio.Event()
    leader_election: LeaderElection | None = None

    # --- Phase 8: Leader election + operator ---
    async def _on_started_leading() -> None:
        """Callback when this instance becomes the leader."""
        LEADER_STATUS.set(1)
        logger.info("became_leader — starting consumer & operator")

        # Start Kafka consumer loop
        consumer_task = asyncio.create_task(_consume_loop(application))
        application.state.consumer_task = consumer_task
        background_tasks.append(consumer_task)

        # Start CRD operator
        if settings.operator_enabled:
            operator_task = asyncio.create_task(
                start_operator(
                    policy_engine=policy_engine,
                    safety_engine=safety_engine,
                    kube_namespace=settings.kube_namespace,
                    stop_event=operator_stop,
                )
            )
            application.state.operator_task = operator_task
            background_tasks.append(operator_task)

    async def _on_stopped_leading() -> None:
        """Callback when this instance loses leadership."""
        LEADER_STATUS.set(0)
        logger.info("lost_leadership — stopping consumer & operator")
        operator_stop.set()

        consumer_task = getattr(application.state, "consumer_task", None)
        if consumer_task:
            consumer_task.cancel()
            await asyncio.gather(consumer_task, return_exceptions=True)

    if settings.leader_election_enabled:
        leader_election = LeaderElection(
            lease_name=settings.leader_lease_name,
            namespace=settings.kube_namespace,
            lease_duration_s=settings.leader_lease_duration_s,
            renew_deadline_s=settings.leader_renew_deadline_s,
            retry_period_s=settings.leader_retry_period_s,
            on_started_leading=_on_started_leading,
            on_stopped_leading=_on_stopped_leading,
        )
        leader_task = asyncio.create_task(leader_election.start())
        background_tasks.append(leader_task)
        application.state.leader_election = leader_election
        logger.info("leader_election_initialized")
    else:
        # No leader election — act as single instance
        await _on_started_leading()

    yield

    # --- Shutdown ---
    if leader_election:
        await leader_election.stop()

    operator_stop.set()

    if feedback_loop:
        await feedback_loop.stop()

    for task in background_tasks:
        task.cancel()
    await asyncio.gather(*background_tasks, return_exceptions=True)

    await producer.stop()
    await k8s_client.close()
    await db.close()
    logger.info("healing_controller_stopped")


app = FastAPI(
    title="Self-Healing Infrastructure — Healing Controller",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(TimingMiddleware)
app.add_middleware(RequestIdMiddleware)
app.include_router(health_router)

# Prometheus self-metrics
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

# Admission webhook sub-app (Phase 8)
if settings.webhook_enabled:
    app.mount("/webhook", webhook_app)


@app.get("/api/v1/policies", tags=["policies"])
async def list_policies():
    """List all active healing policies."""
    return {"policies": app.state.policy_engine.policies}


@app.post("/api/v1/policies", tags=["policies"])
async def add_policy(policy: dict):
    """Add a new healing policy at runtime."""
    app.state.policy_engine.add_policy(policy)
    return {"status": "added", "name": policy.get("name")}


@app.delete("/api/v1/policies/{name}", tags=["policies"])
async def remove_policy(name: str):
    """Remove a healing policy."""
    removed = app.state.policy_engine.remove_policy(name)
    if not removed:
        return {"status": "not_found", "name": name}
    return {"status": "removed", "name": name}


@app.post("/api/v1/circuit-breaker/{action_key}/reset", tags=["safety"])
async def reset_circuit_breaker(action_key: str):
    """Manually reset a circuit breaker."""
    app.state.safety_engine.reset_circuit(action_key)
    return {"status": "reset", "action_key": action_key}


# ---- Runbook endpoints ----

@app.get("/api/v1/runbooks", tags=["runbooks"])
async def list_runbooks():
    """List all registered runbooks."""
    engine: RunbookEngine = app.state.runbook_engine
    return {"runbooks": engine.registered_runbooks}


@app.post("/api/v1/runbooks/execute", tags=["runbooks"])
async def execute_runbook(body: dict):
    """Manually execute a runbook by policy name."""
    policy_name = body.get("policy_name")
    target = body.get("target")
    namespace = body.get("namespace", settings.kube_namespace)

    if not policy_name or not target:
        raise HTTPException(status_code=400, detail="policy_name and target are required")

    engine: RunbookEngine = app.state.runbook_engine
    if engine.get_runbook(policy_name) is None:
        raise HTTPException(status_code=404, detail=f"No runbook for policy '{policy_name}'")

    result = await engine.execute(
        policy_name=policy_name,
        target=target,
        namespace=namespace,
        k8s_client=app.state.k8s_client,
    )

    status_str = result.overall_status.value if hasattr(result.overall_status, "value") else str(result.overall_status)
    RUNBOOK_EXECUTIONS.labels(runbook_name=result.runbook_name, status=status_str).inc()

    return {
        "runbook": result.runbook_name,
        "status": status_str,
        "steps": [
            {"name": s.step_name, "status": s.status.value if hasattr(s.status, "value") else str(s.status), "message": s.message}
            for s in result.steps
        ],
    }


@app.get("/api/v1/runbooks/history", tags=["runbooks"])
async def runbook_history():
    """Return recent runbook execution history (in-memory)."""
    engine: RunbookEngine = app.state.runbook_engine
    return {"stats": engine.stats, "history_count": len(engine.history)}


# ---- Rollback endpoints ----

@app.get("/api/v1/rollbacks/stats", tags=["rollback"])
async def rollback_stats():
    """Return rollback orchestrator statistics."""
    orch: RollbackOrchestrator = app.state.rollback_orchestrator
    return {"stats": orch.stats}


# ---- Audit / action history endpoints ----

@app.get("/api/v1/actions/history", tags=["audit"])
async def action_history(
    target: str | None = Query(None),
    status: str | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """Query persisted healing action history."""
    repo: AuditRepository = app.state.audit_repo
    actions, total = await repo.list_actions(target=target, status=status, limit=limit, offset=offset)
    return {
        "actions": [a.to_dict() for a in actions],
        "total": total,
        "limit": limit,
        "offset": offset,
    }


@app.get("/api/v1/runbooks/executions", tags=["audit"])
async def runbook_execution_history(
    target: str | None = Query(None),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """Query persisted runbook execution history."""
    repo: AuditRepository = app.state.audit_repo
    records, total = await repo.list_runbook_executions(target=target, limit=limit, offset=offset)
    return {
        "executions": [r.to_dict() for r in records],
        "total": total,
        "limit": limit,
        "offset": offset,
    }


@app.get("/api/v1/analytics/action-counts", tags=["analytics"])
async def analytics_action_counts(hours: int = Query(24, ge=1, le=168)):
    """Action count breakdown by type and status."""
    repo: AuditRepository = app.state.audit_repo
    by_type = await repo.action_counts_by_type(hours=hours)
    by_status = await repo.action_counts_by_status(hours=hours)
    return {"by_type": by_type, "by_status": by_status, "hours": hours}


# ---- Phase 8: Feedback loop endpoints ----

@app.get("/api/v1/feedback/stats", tags=["feedback"])
async def feedback_stats():
    """Return feedback loop statistics."""
    fl: FeedbackLoop | None = getattr(app.state, "feedback_loop", None)
    if fl is None:
        return {"enabled": False}
    return {"enabled": True, **fl.stats}


@app.get("/api/v1/feedback/results", tags=["feedback"])
async def feedback_results(limit: int = Query(50, ge=1, le=200)):
    """Return recent feedback verification results."""
    fl: FeedbackLoop | None = getattr(app.state, "feedback_loop", None)
    if fl is None:
        return {"enabled": False, "results": []}
    results = fl.results[-limit:]
    return {
        "enabled": True,
        "results": [
            {
                "feedback_id": r.feedback_id,
                "action_id": r.action_id,
                "policy_name": r.policy_name,
                "target": r.target,
                "outcome": r.outcome.value,
                "health_score": r.health_score,
                "details": r.details,
                "verified_at": r.verified_at.isoformat(),
            }
            for r in results
        ],
    }


# ---- Phase 8: Leader election endpoint ----

@app.get("/api/v1/leader", tags=["leader"])
async def leader_status():
    """Return leader election status."""
    le: LeaderElection | None = getattr(app.state, "leader_election", None)
    if le is None:
        return {"leader_election_enabled": False, "is_leader": True}
    return {
        "leader_election_enabled": True,
        "is_leader": le.is_leader,
        "identity": le.identity,
        "lease_name": le.lease_name,
    }


# ---- Phase 8: Operator status endpoint ----

@app.get("/api/v1/operator/status", tags=["operator"])
async def operator_status():
    """Return operator status and synced policy count."""
    return {
        "operator_enabled": settings.operator_enabled,
        "leader_election_enabled": settings.leader_election_enabled,
        "feedback_enabled": settings.feedback_enabled,
        "webhook_enabled": settings.webhook_enabled,
        "synced_policies": len(app.state.policy_engine.policies),
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "src.main:app",
        host="0.0.0.0",
        port=settings.port,
        reload=settings.environment == "dev",
    )
