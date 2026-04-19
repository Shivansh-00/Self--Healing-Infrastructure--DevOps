"""Rollback Orchestrator — dependency-aware rollback chains with state tracking.

Tracks every executed action in a dependency graph.  When a healing sequence
fails (or a post-action health check detects degradation), the orchestrator
walks the graph backwards and rolls back each action in safe reverse order.

Key features:
    - Dependency graph of executed actions
    - Reverse-order rollback respecting dependencies
    - Per-action rollback state machine (pending → rolling_back → rolled_back | failed)
    - Configurable rollback strategies: ``full``, ``partial``, ``none``
    - Aggregate rollback result with per-action detail
"""

from __future__ import annotations

import time
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any
from uuid import uuid4

from shared.logging import get_logger
from shared.schemas import ActionStatus, ActionType

from .actions import get_action_plugin

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Data types
# ---------------------------------------------------------------------------

class RollbackStrategy(str, Enum):
    FULL = "full"           # Roll back all completed actions
    PARTIAL = "partial"     # Roll back only the failed step's chain
    NONE = "none"           # No automatic rollback


class RollbackState(str, Enum):
    PENDING = "pending"
    ROLLING_BACK = "rolling_back"
    ROLLED_BACK = "rolled_back"
    FAILED = "failed"
    SKIPPED = "skipped"


@dataclass
class ActionRecord:
    """Tracks a single executed action for rollback purposes."""
    record_id: str = field(default_factory=lambda: str(uuid4()))
    action_type: str = ""
    target: str = ""
    namespace: str = ""
    params: dict[str, Any] = field(default_factory=dict)
    executed_at: float = 0.0
    depends_on: list[str] = field(default_factory=list)  # record_ids
    rollback_state: RollbackState = RollbackState.PENDING
    rollback_message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_id": self.record_id,
            "action_type": self.action_type,
            "target": self.target,
            "namespace": self.namespace,
            "rollback_state": self.rollback_state.value,
            "rollback_message": self.rollback_message,
        }


@dataclass
class RollbackPlan:
    """Ordered list of actions to roll back with metadata."""
    plan_id: str = field(default_factory=lambda: str(uuid4()))
    strategy: RollbackStrategy = RollbackStrategy.FULL
    actions: list[ActionRecord] = field(default_factory=list)
    created_at: float = field(default_factory=time.monotonic)

    @property
    def ordered_actions(self) -> list[ActionRecord]:
        """Return actions in reverse execution order for rollback."""
        return list(reversed(self.actions))


@dataclass
class RollbackResult:
    """Aggregate result of a rollback operation."""
    plan_id: str = ""
    total_actions: int = 0
    rolled_back: int = 0
    failed: int = 0
    skipped: int = 0
    duration_ms: float = 0.0
    details: list[dict[str, Any]] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return self.failed == 0 and self.rolled_back > 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "plan_id": self.plan_id,
            "success": self.success,
            "total_actions": self.total_actions,
            "rolled_back": self.rolled_back,
            "failed": self.failed,
            "skipped": self.skipped,
            "duration_ms": round(self.duration_ms, 2),
            "details": self.details,
        }


# ---------------------------------------------------------------------------
# Orchestrator
# ---------------------------------------------------------------------------

class RollbackOrchestrator:
    """Manages action tracking and orchestrates reverse rollbacks."""

    def __init__(self, strategy: RollbackStrategy = RollbackStrategy.FULL):
        self._strategy = strategy
        # session_id → list of ActionRecords (execution chain per healing session)
        self._sessions: dict[str, list[ActionRecord]] = defaultdict(list)
        self._history: list[RollbackResult] = []
        self._max_history = 200

    @property
    def strategy(self) -> RollbackStrategy:
        return self._strategy

    @strategy.setter
    def strategy(self, value: RollbackStrategy) -> None:
        self._strategy = value

    # ---- Action tracking ----

    def track_action(
        self,
        session_id: str,
        action_type: str,
        target: str,
        namespace: str,
        params: dict[str, Any] | None = None,
        depends_on: list[str] | None = None,
    ) -> ActionRecord:
        """Record an executed action in the dependency chain."""
        record = ActionRecord(
            action_type=action_type,
            target=target,
            namespace=namespace,
            params=dict(params or {}),
            executed_at=time.monotonic(),
            depends_on=list(depends_on or []),
        )
        self._sessions[session_id].append(record)
        logger.debug(
            "action_tracked",
            session=session_id,
            record_id=record.record_id,
            action=action_type,
            target=target,
        )
        return record

    def get_session_actions(self, session_id: str) -> list[ActionRecord]:
        return list(self._sessions.get(session_id, []))

    # ---- Plan generation ----

    def create_plan(
        self,
        session_id: str,
        failed_record_id: str | None = None,
    ) -> RollbackPlan:
        """
        Build a rollback plan for the session.

        Args:
            session_id: Healing session to roll back.
            failed_record_id: If strategy is PARTIAL, only rollback the
                              dependency chain leading to this record.
        """
        actions = self._sessions.get(session_id, [])
        if not actions:
            return RollbackPlan(actions=[])

        if self._strategy == RollbackStrategy.NONE:
            return RollbackPlan(strategy=RollbackStrategy.NONE, actions=[])

        if self._strategy == RollbackStrategy.PARTIAL and failed_record_id:
            chain = self._resolve_chain(actions, failed_record_id)
        else:
            chain = list(actions)

        return RollbackPlan(strategy=self._strategy, actions=chain)

    def _resolve_chain(
        self,
        actions: list[ActionRecord],
        target_id: str,
    ) -> list[ActionRecord]:
        """Resolve the dependency chain leading to target_id."""
        by_id = {a.record_id: a for a in actions}
        chain: list[ActionRecord] = []
        visited: set[str] = set()

        def _walk(rid: str) -> None:
            if rid in visited or rid not in by_id:
                return
            visited.add(rid)
            record = by_id[rid]
            for dep_id in record.depends_on:
                _walk(dep_id)
            chain.append(record)

        _walk(target_id)
        return chain

    # ---- Rollback execution ----

    async def execute_rollback(
        self,
        plan: RollbackPlan,
        k8s_client=None,
    ) -> RollbackResult:
        """Execute the rollback plan in reverse order."""
        result = RollbackResult(
            plan_id=plan.plan_id,
            total_actions=len(plan.actions),
        )
        start = time.monotonic()

        if plan.strategy == RollbackStrategy.NONE or not plan.actions:
            result.skipped = len(plan.actions)
            result.duration_ms = (time.monotonic() - start) * 1000
            self._store_result(result)
            return result

        for record in plan.ordered_actions:
            record.rollback_state = RollbackState.ROLLING_BACK

            try:
                action_type = ActionType(record.action_type)
            except ValueError:
                record.rollback_state = RollbackState.SKIPPED
                record.rollback_message = f"Unknown action type: {record.action_type}"
                result.skipped += 1
                result.details.append(record.to_dict())
                continue

            plugin = get_action_plugin(action_type)
            if plugin is None:
                record.rollback_state = RollbackState.SKIPPED
                record.rollback_message = f"No plugin for: {record.action_type}"
                result.skipped += 1
                result.details.append(record.to_dict())
                continue

            try:
                status, message = await plugin.rollback(
                    target=record.target,
                    namespace=record.namespace,
                    params=record.params,
                    k8s_client=k8s_client,
                )

                if status in (ActionStatus.ROLLED_BACK, ActionStatus.SUCCESS):
                    record.rollback_state = RollbackState.ROLLED_BACK
                    record.rollback_message = message
                    result.rolled_back += 1
                else:
                    record.rollback_state = RollbackState.FAILED
                    record.rollback_message = message
                    result.failed += 1

            except Exception as exc:
                record.rollback_state = RollbackState.FAILED
                record.rollback_message = str(exc)
                result.failed += 1
                logger.error(
                    "rollback_action_failed",
                    record_id=record.record_id,
                    action=record.action_type,
                    error=str(exc),
                )

            result.details.append(record.to_dict())

        result.duration_ms = (time.monotonic() - start) * 1000
        self._store_result(result)

        logger.info(
            "rollback_completed",
            plan_id=plan.plan_id,
            rolled_back=result.rolled_back,
            failed=result.failed,
            skipped=result.skipped,
            duration_ms=round(result.duration_ms, 2),
        )
        return result

    # ---- Session cleanup ----

    def clear_session(self, session_id: str) -> None:
        self._sessions.pop(session_id, None)

    # ---- History ----

    def _store_result(self, result: RollbackResult) -> None:
        self._history.append(result)
        if len(self._history) > self._max_history:
            self._history = self._history[-self._max_history:]

    @property
    def recent_rollbacks(self) -> list[dict[str, Any]]:
        return [r.to_dict() for r in self._history[-50:]]

    @property
    def stats(self) -> dict[str, Any]:
        total = len(self._history)
        successful = sum(1 for r in self._history if r.success)
        return {
            "total_rollbacks": total,
            "successful": successful,
            "failed": total - successful,
            "active_sessions": len(self._sessions),
            "strategy": self._strategy.value,
        }
