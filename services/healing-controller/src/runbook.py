"""Runbook Engine — multi-step healing workflows with conditional branching.

A *runbook* is a declarative description of a healing workflow:
    {
        "name": "high-error-rate-full-remediation",
        "description": "Rollback, verify, notify, scale if needed",
        "steps": [
            {"name": "rollback", "action": "rollback", "params": {...}, "on_failure": "notify-failure"},
            {"name": "verify",   "type": "health_check", "check": {...}, "on_failure": "scale-up"},
            {"name": "scale-up", "action": "scale_up", "params": {"delta": 2}},
            {"name": "notify-failure", "action": "notify", "params": {...}, "terminal": true},
        ],
        "timeout": "15m",
        "rollback_on_failure": true,
    }

Step types:
    - ``action``       — execute a K8s action plugin
    - ``health_check`` — run a health verification probe
    - ``wait``         — sleep for a duration
    - ``parallel``     — fan-out sub-steps and fan-in on all success
    - ``condition``    — branch based on a predicate expression
"""

from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from typing import Any
from uuid import uuid4

from shared.logging import get_logger
from shared.schemas import ActionStatus

logger = get_logger(__name__)


# ---------------------------------------------------------------------------
# Data types
# ---------------------------------------------------------------------------

class StepStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    TIMED_OUT = "timed_out"


@dataclass
class StepResult:
    step_name: str
    status: StepStatus
    message: str = ""
    duration_ms: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class RunbookResult:
    runbook_name: str
    run_id: str = field(default_factory=lambda: str(uuid4()))
    overall_status: StepStatus = StepStatus.PENDING
    steps: list[StepResult] = field(default_factory=list)
    started_at: float = 0.0
    finished_at: float = 0.0
    rollback_performed: bool = False

    @property
    def duration_ms(self) -> float:
        if self.finished_at and self.started_at:
            return (self.finished_at - self.started_at) * 1000
        return 0.0

    def to_dict(self) -> dict[str, Any]:
        return {
            "runbook_name": self.runbook_name,
            "run_id": self.run_id,
            "overall_status": self.overall_status.value,
            "duration_ms": round(self.duration_ms, 2),
            "rollback_performed": self.rollback_performed,
            "steps": [
                {
                    "name": s.step_name,
                    "status": s.status.value,
                    "message": s.message,
                    "duration_ms": round(s.duration_ms, 2),
                }
                for s in self.steps
            ],
        }


# ---------------------------------------------------------------------------
# Runbook catalogue
# ---------------------------------------------------------------------------

# Built-in runbooks mapped by policy name → runbook definition
DEFAULT_RUNBOOKS: dict[str, dict[str, Any]] = {
    "high-error-rate-rollback": {
        "name": "high-error-rate-full-remediation",
        "description": "Rollback deployment, verify health, scale if health-check fails",
        "steps": [
            {
                "name": "rollback-deployment",
                "type": "action",
                "action": "rollback",
                "params": {"revisions": 1, "waitForReady": True, "readyTimeout": "5m"},
            },
            {
                "name": "post-rollback-verify",
                "type": "health_check",
                "check": {
                    "type": "deployment_ready",
                    "timeout": "120s",
                    "interval": "10s",
                },
                "on_failure": "emergency-scale",
            },
            {
                "name": "emergency-scale",
                "type": "action",
                "action": "scale_up",
                "params": {"delta": 3},
                "condition": "previous_failed",
            },
        ],
        "timeout": "15m",
        "rollback_on_failure": True,
    },
    "high-cpu-scale-up": {
        "name": "cpu-pressure-remediation",
        "description": "Scale up, verify CPU drops, scale down if stable",
        "steps": [
            {
                "name": "scale-up",
                "type": "action",
                "action": "scale_up",
                "params": {"delta": 2},
            },
            {
                "name": "wait-for-scale",
                "type": "wait",
                "duration": "60s",
            },
            {
                "name": "verify-cpu",
                "type": "health_check",
                "check": {
                    "type": "deployment_ready",
                    "timeout": "120s",
                    "interval": "15s",
                },
            },
        ],
        "timeout": "10m",
        "rollback_on_failure": True,
    },
    "high-memory-restart": {
        "name": "memory-pressure-remediation",
        "description": "Restart pod, verify it comes back healthy",
        "steps": [
            {
                "name": "restart-pod",
                "type": "action",
                "action": "restart_pod",
                "params": {},
            },
            {
                "name": "wait-for-pod",
                "type": "wait",
                "duration": "30s",
            },
            {
                "name": "verify-pod-health",
                "type": "health_check",
                "check": {
                    "type": "deployment_ready",
                    "timeout": "90s",
                    "interval": "10s",
                },
            },
        ],
        "timeout": "5m",
        "rollback_on_failure": False,
    },
}


class RunbookEngine:
    """Executes multi-step healing runbooks with branching and rollback."""

    def __init__(
        self,
        action_executor=None,
        health_verifier=None,
    ):
        self._runbooks: dict[str, dict[str, Any]] = dict(DEFAULT_RUNBOOKS)
        self._action_executor = action_executor
        self._health_verifier = health_verifier
        self._history: list[RunbookResult] = []
        self._max_history = 500

    # ---- Catalogue management ----

    def register_runbook(self, policy_name: str, runbook: dict[str, Any]) -> None:
        """Register (or override) a runbook for a policy."""
        self._runbooks[policy_name] = runbook
        logger.info("runbook_registered", policy=policy_name, name=runbook.get("name"))

    def unregister_runbook(self, policy_name: str) -> bool:
        if policy_name in self._runbooks:
            del self._runbooks[policy_name]
            return True
        return False

    def get_runbook(self, policy_name: str) -> dict[str, Any] | None:
        return self._runbooks.get(policy_name)

    @property
    def registered_runbooks(self) -> list[str]:
        return list(self._runbooks.keys())

    # ---- Execution ----

    async def execute(
        self,
        policy_name: str,
        target: str,
        namespace: str,
        context: dict[str, Any] | None = None,
        k8s_client=None,
    ) -> RunbookResult:
        """
        Execute the runbook associated with *policy_name*.

        Falls back to a single-step runbook wrapping the original action
        if no multi-step runbook is registered.
        """
        runbook = self._runbooks.get(policy_name)
        if runbook is None:
            return RunbookResult(
                runbook_name=f"<missing:{policy_name}>",
                overall_status=StepStatus.FAILED,
                steps=[StepResult("lookup", StepStatus.FAILED, "No runbook registered")],
            )

        result = RunbookResult(runbook_name=runbook.get("name", policy_name))
        result.started_at = time.monotonic()

        timeout = _parse_duration(runbook.get("timeout", "10m"))
        deadline = result.started_at + timeout
        ctx = dict(context or {})
        ctx["_previous_status"] = StepStatus.PENDING

        steps = runbook.get("steps", [])
        completed_actions: list[dict[str, Any]] = []

        try:
            for step_def in steps:
                if time.monotonic() > deadline:
                    result.steps.append(
                        StepResult(step_def["name"], StepStatus.TIMED_OUT, "Runbook timeout exceeded")
                    )
                    result.overall_status = StepStatus.TIMED_OUT
                    break

                # Conditional step — skip if condition not met
                condition = step_def.get("condition")
                if condition and not self._evaluate_condition(condition, ctx):
                    result.steps.append(
                        StepResult(step_def["name"], StepStatus.SKIPPED, f"Condition '{condition}' not met")
                    )
                    continue

                step_result = await self._execute_step(
                    step_def, target, namespace, ctx, k8s_client, deadline
                )
                result.steps.append(step_result)

                ctx["_previous_status"] = step_result.status

                if step_result.status == StepStatus.SUCCESS:
                    if step_def.get("type") == "action":
                        completed_actions.append(step_def)
                elif step_result.status in (StepStatus.FAILED, StepStatus.TIMED_OUT):
                    # Handle on_failure branch
                    on_failure = step_def.get("on_failure")
                    if on_failure:
                        branch_step = self._find_step(steps, on_failure)
                        if branch_step:
                            branch_result = await self._execute_step(
                                branch_step, target, namespace, ctx, k8s_client, deadline
                            )
                            result.steps.append(branch_result)
                            if branch_result.status == StepStatus.SUCCESS:
                                ctx["_previous_status"] = StepStatus.SUCCESS
                                continue
                    # No branch recovery — runbook fails
                    result.overall_status = StepStatus.FAILED
                    break
            else:
                # All steps completed without break
                result.overall_status = StepStatus.SUCCESS

        except asyncio.CancelledError:
            result.overall_status = StepStatus.FAILED
            result.steps.append(StepResult("_cancelled", StepStatus.FAILED, "Execution cancelled"))
        except Exception as exc:
            result.overall_status = StepStatus.FAILED
            result.steps.append(StepResult("_error", StepStatus.FAILED, str(exc)))

        # Rollback if configured and runbook failed
        if (
            result.overall_status in (StepStatus.FAILED, StepStatus.TIMED_OUT)
            and runbook.get("rollback_on_failure")
            and completed_actions
        ):
            await self._rollback_actions(
                completed_actions, target, namespace, k8s_client, result
            )
            result.rollback_performed = True

        result.finished_at = time.monotonic()

        # Store history
        self._history.append(result)
        if len(self._history) > self._max_history:
            self._history = self._history[-self._max_history:]

        logger.info(
            "runbook_completed",
            runbook=runbook.get("name"),
            status=result.overall_status.value,
            steps=len(result.steps),
            duration_ms=round(result.duration_ms, 2),
        )
        return result

    # ---- Step dispatch ----

    async def _execute_step(
        self,
        step_def: dict[str, Any],
        target: str,
        namespace: str,
        ctx: dict[str, Any],
        k8s_client,
        deadline: float,
    ) -> StepResult:
        step_type = step_def.get("type", "action")
        step_name = step_def["name"]
        start = time.monotonic()

        try:
            if step_type == "action":
                sr = await self._exec_action_step(step_def, target, namespace, k8s_client)
            elif step_type == "health_check":
                sr = await self._exec_health_step(step_def, target, namespace, k8s_client)
            elif step_type == "wait":
                sr = await self._exec_wait_step(step_def, deadline)
            elif step_type == "parallel":
                sr = await self._exec_parallel_step(step_def, target, namespace, ctx, k8s_client, deadline)
            else:
                sr = StepResult(step_name, StepStatus.FAILED, f"Unknown step type: {step_type}")
        except asyncio.TimeoutError:
            sr = StepResult(step_name, StepStatus.TIMED_OUT, "Step timed out")
        except Exception as exc:
            sr = StepResult(step_name, StepStatus.FAILED, f"Step error: {exc}")

        sr.duration_ms = (time.monotonic() - start) * 1000
        return sr

    async def _exec_action_step(
        self,
        step_def: dict[str, Any],
        target: str,
        namespace: str,
        k8s_client,
    ) -> StepResult:
        """Execute a K8s action through the action executor."""
        if self._action_executor is None:
            return StepResult(step_def["name"], StepStatus.FAILED, "No action executor configured")

        action_type_str = step_def.get("action", "")
        params = dict(step_def.get("params", {}))

        status, message = await self._action_executor.execute(
            action_type_str, target, namespace, params, k8s_client
        )
        step_status = StepStatus.SUCCESS if status == ActionStatus.SUCCESS else StepStatus.FAILED
        return StepResult(step_def["name"], step_status, message)

    async def _exec_health_step(
        self,
        step_def: dict[str, Any],
        target: str,
        namespace: str,
        k8s_client,
    ) -> StepResult:
        """Run a health verification check."""
        if self._health_verifier is None:
            return StepResult(step_def["name"], StepStatus.FAILED, "No health verifier configured")

        check_cfg = step_def.get("check", {})
        passed, message = await self._health_verifier.verify(
            target, namespace, check_cfg, k8s_client
        )
        status = StepStatus.SUCCESS if passed else StepStatus.FAILED
        return StepResult(step_def["name"], status, message)

    async def _exec_wait_step(
        self,
        step_def: dict[str, Any],
        deadline: float,
    ) -> StepResult:
        """Sleep for the configured duration (capped by runbook deadline)."""
        duration = _parse_duration(step_def.get("duration", "30s"))
        max_wait = max(0, deadline - time.monotonic())
        actual = min(duration, max_wait)
        await asyncio.sleep(actual)
        return StepResult(step_def["name"], StepStatus.SUCCESS, f"Waited {actual:.0f}s")

    async def _exec_parallel_step(
        self,
        step_def: dict[str, Any],
        target: str,
        namespace: str,
        ctx: dict[str, Any],
        k8s_client,
        deadline: float,
    ) -> StepResult:
        """Fan-out sub-steps and fan-in — all must succeed."""
        sub_steps = step_def.get("steps", [])
        tasks = [
            self._execute_step(ss, target, namespace, ctx, k8s_client, deadline)
            for ss in sub_steps
        ]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        all_ok = True
        messages = []
        for r in results:
            if isinstance(r, Exception):
                all_ok = False
                messages.append(f"error: {r}")
            elif r.status != StepStatus.SUCCESS:
                all_ok = False
                messages.append(f"{r.step_name}: {r.message}")
            else:
                messages.append(f"{r.step_name}: ok")

        status = StepStatus.SUCCESS if all_ok else StepStatus.FAILED
        return StepResult(step_def["name"], status, "; ".join(messages))

    # ---- Branching helpers ----

    @staticmethod
    def _find_step(steps: list[dict], name: str) -> dict[str, Any] | None:
        for s in steps:
            if s.get("name") == name:
                return s
        return None

    @staticmethod
    def _evaluate_condition(condition: str, ctx: dict[str, Any]) -> bool:
        """Simple built-in condition evaluator (no eval)."""
        prev = ctx.get("_previous_status", StepStatus.PENDING)
        if condition == "previous_failed":
            return prev in (StepStatus.FAILED, StepStatus.TIMED_OUT)
        if condition == "previous_success":
            return prev == StepStatus.SUCCESS
        if condition == "always":
            return True
        return False

    # ---- Rollback ----

    async def _rollback_actions(
        self,
        completed_actions: list[dict[str, Any]],
        target: str,
        namespace: str,
        k8s_client,
        result: RunbookResult,
    ) -> None:
        """Rollback completed actions in reverse order."""
        if self._action_executor is None:
            return

        for step_def in reversed(completed_actions):
            action_type_str = step_def.get("action", "")
            params = dict(step_def.get("params", {}))
            try:
                rb_status, rb_msg = await self._action_executor.rollback(
                    action_type_str, target, namespace, params, k8s_client
                )
                result.steps.append(
                    StepResult(
                        f"rollback:{step_def['name']}",
                        StepStatus.SUCCESS if rb_status in (ActionStatus.ROLLED_BACK, ActionStatus.SUCCESS) else StepStatus.FAILED,
                        rb_msg,
                    )
                )
            except Exception as exc:
                result.steps.append(
                    StepResult(f"rollback:{step_def['name']}", StepStatus.FAILED, str(exc))
                )

    # ---- History ----

    @property
    def recent_runs(self) -> list[dict[str, Any]]:
        return [r.to_dict() for r in self._history[-50:]]

    @property
    def stats(self) -> dict[str, Any]:
        total = len(self._history)
        by_status: dict[str, int] = defaultdict(int)
        for r in self._history:
            by_status[r.overall_status.value] += 1
        return {
            "total_runs": total,
            "by_status": dict(by_status),
            "registered_runbooks": len(self._runbooks),
        }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _parse_duration(s: str | int | float) -> float:
    """Parse '5m' → 300, '2h' → 7200, '30s' → 30."""
    if isinstance(s, (int, float)):
        return float(s)
    s = str(s).strip().lower()
    if s.endswith("m"):
        return float(s[:-1]) * 60
    if s.endswith("h"):
        return float(s[:-1]) * 3600
    if s.endswith("s"):
        return float(s[:-1])
    return float(s)
