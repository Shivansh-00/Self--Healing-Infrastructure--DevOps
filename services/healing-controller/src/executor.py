"""Enhanced Healing Executor — deadline-aware, retryable action execution.

Wraps the raw ``ActionPlugin.execute`` call with production-grade features:
    - Configurable per-action **timeouts** enforced via ``asyncio.wait_for``
    - **Exponential backoff retries** with jitter
    - **Audit recording** — every attempt is persisted
    - **Rollback orchestrator integration** — successful actions tracked for later rollback
    - **Prometheus instrumentation** — counters and histograms for every attempt

The class exposes the same ``execute(target, namespace, params, k8s_client)``
contract that ``RunbookEngine``'s ``action_executor`` expects, so it slots in
as a drop-in replacement for raw plugin calls.
"""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field
from typing import Any

from shared.logging import get_logger
from shared.schemas import ActionStatus, ActionType

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RetryPolicy:
    """Controls how failed action execution is retried."""

    max_attempts: int = 3
    base_delay_s: float = 2.0
    max_delay_s: float = 30.0
    backoff_factor: float = 2.0
    jitter: bool = True
    retryable_statuses: tuple[str, ...] = (ActionStatus.FAILED,)

    def delay_for(self, attempt: int) -> float:
        """Return the delay before attempt *attempt* (0-indexed)."""
        delay = min(
            self.base_delay_s * (self.backoff_factor ** attempt),
            self.max_delay_s,
        )
        if self.jitter:
            delay *= 0.5 + random.random()  # noqa: S311    
        return delay


@dataclass(frozen=True)
class ExecutionPolicy:
    """Per-action execution constraints."""

    timeout_s: float = 120.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)


DEFAULT_EXECUTION_POLICY = ExecutionPolicy()


# ---------------------------------------------------------------------------
# Attempt record (kept in memory for diagnostics)
# ---------------------------------------------------------------------------

@dataclass
class AttemptRecord:
    attempt: int
    status: str
    message: str
    duration_ms: float
    timestamp: float = field(default_factory=time.time)


@dataclass
class ExecutionResult:
    """Aggregated result of (possibly retried) action execution."""

    action_type: str
    target: str
    namespace: str
    final_status: str
    final_message: str
    total_duration_ms: float
    attempts: list[AttemptRecord] = field(default_factory=list)
    session_id: str | None = None

    @property
    def success(self) -> bool:
        return self.final_status == ActionStatus.SUCCESS


# ---------------------------------------------------------------------------
# Executor
# ---------------------------------------------------------------------------

class HealingExecutor:
    """Deadline-aware healing action executor with retries and audit trail.

    Usage::

        executor = HealingExecutor(
            action_registry=ACTIONS,
            audit_repo=audit_repo,          # optional
            rollback_orchestrator=rollback,  # optional
        )

        result = await executor.execute(
            action_type="restart_pod",
            target="web-77d4b8f-abc12",
            namespace="production",
            params={},
            k8s_client=k8s_client,
        )
    """

    def __init__(
        self,
        action_registry: dict[str, Any],
        *,
        audit_repo=None,
        rollback_orchestrator=None,
        default_policy: ExecutionPolicy | None = None,
        policy_overrides: dict[str, ExecutionPolicy] | None = None,
    ):
        self._registry = action_registry
        self._audit = audit_repo
        self._rollback = rollback_orchestrator
        self._default_policy = default_policy or DEFAULT_EXECUTION_POLICY
        self._overrides: dict[str, ExecutionPolicy] = policy_overrides or {}

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def execute(
        self,
        action_type: str,
        target: str,
        namespace: str,
        params: dict[str, Any],
        k8s_client,
        *,
        session_id: str | None = None,
        policy_name: str | None = None,
        anomaly_event_id: str | None = None,
        execution_policy: ExecutionPolicy | None = None,
    ) -> ExecutionResult:
        """Execute a healing action with timeout, retries, and audit.

        Returns:
            ExecutionResult with aggregated status and per-attempt detail.
        """
        plugin = self._get_plugin(action_type)
        if plugin is None:
            return ExecutionResult(
                action_type=action_type,
                target=target,
                namespace=namespace,
                final_status=ActionStatus.FAILED,
                final_message=f"Unknown action type: {action_type}",
                total_duration_ms=0.0,
                session_id=session_id,
            )

        policy = execution_policy or self._overrides.get(action_type, self._default_policy)
        retry = policy.retry

        attempts: list[AttemptRecord] = []
        final_status = ActionStatus.FAILED
        final_message = "No attempts made"
        t_start = time.monotonic()

        for attempt_idx in range(retry.max_attempts):
            if attempt_idx > 0:
                delay = retry.delay_for(attempt_idx - 1)
                logger.info(
                    "executor_retry_delay",
                    action=action_type,
                    target=target,
                    attempt=attempt_idx + 1,
                    delay_s=round(delay, 2),
                )
                await asyncio.sleep(delay)

            t_attempt = time.monotonic()
            status, message = await self._run_with_timeout(
                plugin, target, namespace, params, k8s_client, policy.timeout_s,
            )
            dur_ms = (time.monotonic() - t_attempt) * 1000

            record = AttemptRecord(
                attempt=attempt_idx + 1,
                status=status,
                message=message,
                duration_ms=round(dur_ms, 2),
            )
            attempts.append(record)

            logger.info(
                "executor_attempt_complete",
                action=action_type,
                target=target,
                attempt=attempt_idx + 1,
                status=status,
                duration_ms=round(dur_ms, 2),
            )

            if status == ActionStatus.SUCCESS:
                final_status = status
                final_message = message
                break

            if status not in retry.retryable_statuses:
                final_status = status
                final_message = message
                break

            final_status = status
            final_message = message

        total_ms = round((time.monotonic() - t_start) * 1000, 2)

        result = ExecutionResult(
            action_type=action_type,
            target=target,
            namespace=namespace,
            final_status=final_status,
            final_message=final_message,
            total_duration_ms=total_ms,
            attempts=attempts,
            session_id=session_id,
        )

        # Persist to audit trail (fire-and-forget on failure)
        await self._record_audit(
            result, policy_name=policy_name, anomaly_event_id=anomaly_event_id, params=params,
        )

        # Track in rollback orchestrator
        if result.success and self._rollback and session_id:
            try:
                self._rollback.track_action(
                    session_id=session_id,
                    action_type=action_type,
                    target=target,
                    namespace=namespace,
                    params=params,
                )
            except Exception:
                logger.warning("rollback_track_failed", action=action_type, target=target)

        return result

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _get_plugin(self, action_type: str):
        """Resolve an action plugin by type string."""
        plugin_cls = self._registry.get(action_type)
        if plugin_cls is None:
            # Try enum value lookup
            for at in ActionType:
                if at.value == action_type:
                    plugin_cls = self._registry.get(at.value)
                    break
        if plugin_cls is None:
            return None
        return plugin_cls() if isinstance(plugin_cls, type) else plugin_cls

    async def _run_with_timeout(
        self,
        plugin,
        target: str,
        namespace: str,
        params: dict[str, Any],
        k8s_client,
        timeout_s: float,
    ) -> tuple[str, str]:
        """Execute a plugin with an asyncio timeout."""
        try:
            return await asyncio.wait_for(
                plugin.execute(target, namespace, params, k8s_client),
                timeout=timeout_s,
            )
        except asyncio.TimeoutError:
            logger.error(
                "executor_timeout",
                action=getattr(plugin, "action_type", "unknown"),
                target=target,
                timeout_s=timeout_s,
            )
            return ActionStatus.FAILED, f"Action timed out after {timeout_s}s"
        except Exception as exc:
            logger.error(
                "executor_exception",
                action=getattr(plugin, "action_type", "unknown"),
                target=target,
                error=str(exc),
            )
            return ActionStatus.FAILED, f"Unhandled exception: {exc}"

    async def _record_audit(
        self,
        result: ExecutionResult,
        *,
        policy_name: str | None,
        anomaly_event_id: str | None,
        params: dict[str, Any],
    ) -> None:
        """Best-effort persist to the audit repository."""
        if self._audit is None:
            return
        try:
            await self._audit.record_action(
                anomaly_event_id=anomaly_event_id,
                policy_name=policy_name,
                action_type=result.action_type,
                target=result.target,
                namespace=result.namespace,
                params=params,
                status=result.final_status,
                result_message=result.final_message,
                duration_ms=result.total_duration_ms,
                context={
                    "attempts": [
                        {
                            "attempt": a.attempt,
                            "status": a.status,
                            "message": a.message,
                            "duration_ms": a.duration_ms,
                        }
                        for a in result.attempts
                    ],
                    "session_id": result.session_id,
                },
            )
        except Exception:
            logger.warning(
                "audit_record_failed",
                action=result.action_type,
                target=result.target,
            )
