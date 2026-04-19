"""Safety engine — rate limiting, circuit breaker, and blast-radius checks."""

from __future__ import annotations

import time
from collections import defaultdict

from shared.logging import get_logger

from .config import settings

logger = get_logger(__name__)


class SafetyEngine:
    """Enforces safety constraints before executing healing actions."""

    def __init__(self):
        # action_key -> list of execution timestamps
        self._action_history: dict[str, list[float]] = defaultdict(list)
        # action_key -> consecutive failure count
        self._failure_counts: dict[str, int] = defaultdict(int)
        # action_key -> last execution timestamp (cooldown)
        self._last_execution: dict[str, float] = {}
        self._circuit_open: dict[str, bool] = defaultdict(lambda: False)

    def check(
        self,
        action_key: str,
        policy_safety: dict | None = None,
    ) -> tuple[bool, str]:
        """
        Evaluate all safety constraints.

        Returns:
            (allowed, reason) — True if action may proceed, False + reason if blocked.
        """
        safety = policy_safety or {}
        now = time.time()

        # --- Circuit breaker ---
        threshold = safety.get(
            "circuit_breaker_threshold", settings.circuit_breaker_threshold
        )
        if self._failure_counts[action_key] >= threshold:
            if not self._circuit_open[action_key]:
                self._circuit_open[action_key] = True
                logger.error(
                    "circuit_breaker_open",
                    action_key=action_key,
                    failures=self._failure_counts[action_key],
                )
            return False, f"Circuit breaker open after {threshold} consecutive failures"

        # --- Cooldown ---
        cooldown = safety.get("cooldownPeriod", settings.default_cooldown_seconds)
        if isinstance(cooldown, str):
            cooldown = _parse_duration(cooldown)
        last = self._last_execution.get(action_key, 0.0)
        if now - last < cooldown:
            remaining = int(cooldown - (now - last))
            return False, f"Cooldown active — {remaining}s remaining"

        # --- Rate limit ---
        max_per_hour = safety.get(
            "maxActionsPerHour", settings.max_actions_per_hour
        )
        one_hour_ago = now - 3600
        recent = [t for t in self._action_history[action_key] if t > one_hour_ago]
        self._action_history[action_key] = recent  # prune
        if len(recent) >= max_per_hour:
            return False, f"Rate limit exceeded ({max_per_hour}/hour)"

        # --- Dry run ---
        if settings.dry_run or safety.get("dryRun", False):
            return False, "Dry-run mode — action would be executed"

        return True, "OK"

    def record_success(self, action_key: str) -> None:
        """Record a successful action execution."""
        now = time.time()
        self._action_history[action_key].append(now)
        self._last_execution[action_key] = now
        self._failure_counts[action_key] = 0
        self._circuit_open[action_key] = False

    def record_failure(self, action_key: str) -> None:
        """Record a failed action execution."""
        now = time.time()
        self._action_history[action_key].append(now)
        self._last_execution[action_key] = now
        self._failure_counts[action_key] += 1

    def reset_circuit(self, action_key: str) -> None:
        """Manually reset a circuit breaker."""
        self._failure_counts[action_key] = 0
        self._circuit_open[action_key] = False
        logger.info("circuit_breaker_reset", action_key=action_key)


def _parse_duration(s: str) -> int:
    """Parse a simple duration string like '10m' or '2h' to seconds."""
    s = s.strip().lower()
    if s.endswith("m"):
        return int(s[:-1]) * 60
    if s.endswith("h"):
        return int(s[:-1]) * 3600
    if s.endswith("s"):
        return int(s[:-1])
    return int(s)
