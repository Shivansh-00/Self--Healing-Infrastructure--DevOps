"""Load Testing Suite — Ramp-up, sustained load, and spike testing patterns."""

from __future__ import annotations

import asyncio
import json
import statistics
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from .benchmark import BenchmarkResult, PerformanceBenchmark, SLA_THRESHOLDS


@dataclass
class LoadPhase:
    """A single phase in a load test scenario."""
    name: str
    rps_target: int
    duration_seconds: int
    ramp_seconds: int = 0  # linear ramp-up within this phase


@dataclass
class LoadTestResult:
    """Result of a complete load test scenario."""
    scenario_name: str
    phases: list[LoadPhase]
    phase_results: list[BenchmarkResult] = field(default_factory=list)
    total_duration_seconds: float = 0.0
    started_at: str = ""
    completed_at: str = ""

    @property
    def total_requests(self) -> int:
        return sum(r.total_requests for r in self.phase_results)

    @property
    def overall_success_rate(self) -> float:
        total = self.total_requests
        ok = sum(r.successful_requests for r in self.phase_results)
        return ok / max(total, 1)

    @property
    def overall_p99_ms(self) -> float:
        all_latencies = []
        for r in self.phase_results:
            all_latencies.extend(r.latencies_ms)
        if not all_latencies:
            return 0.0
        sorted_lat = sorted(all_latencies)
        idx = int(len(sorted_lat) * 0.99)
        return sorted_lat[min(idx, len(sorted_lat) - 1)]

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario_name,
            "total_requests": self.total_requests,
            "success_rate": round(self.overall_success_rate, 4),
            "p99_ms": round(self.overall_p99_ms, 2),
            "duration_seconds": round(self.total_duration_seconds, 2),
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "phases": [
                {
                    "name": phase.name,
                    "rps_target": phase.rps_target,
                    "duration_seconds": phase.duration_seconds,
                    "result": result.to_dict(),
                }
                for phase, result in zip(self.phases, self.phase_results)
            ],
        }


# ── Pre-defined load test scenarios ─────────────────────────

RAMP_UP_SCENARIO = [
    LoadPhase("warmup", rps_target=10, duration_seconds=10),
    LoadPhase("ramp-25%", rps_target=50, duration_seconds=30, ramp_seconds=10),
    LoadPhase("ramp-50%", rps_target=100, duration_seconds=30, ramp_seconds=10),
    LoadPhase("ramp-75%", rps_target=200, duration_seconds=30, ramp_seconds=10),
    LoadPhase("ramp-100%", rps_target=400, duration_seconds=30, ramp_seconds=10),
    LoadPhase("peak", rps_target=500, duration_seconds=60),
    LoadPhase("cooldown", rps_target=50, duration_seconds=20, ramp_seconds=10),
]

SUSTAINED_SCENARIO = [
    LoadPhase("warmup", rps_target=50, duration_seconds=10),
    LoadPhase("sustained", rps_target=200, duration_seconds=300),
    LoadPhase("cooldown", rps_target=20, duration_seconds=10),
]

SPIKE_SCENARIO = [
    LoadPhase("baseline", rps_target=50, duration_seconds=30),
    LoadPhase("spike-1", rps_target=1000, duration_seconds=15),
    LoadPhase("recover-1", rps_target=50, duration_seconds=30),
    LoadPhase("spike-2", rps_target=2000, duration_seconds=10),
    LoadPhase("recover-2", rps_target=50, duration_seconds=30),
    LoadPhase("spike-3", rps_target=500, duration_seconds=20),
    LoadPhase("final-recover", rps_target=50, duration_seconds=30),
]

SOAK_SCENARIO = [
    LoadPhase("warmup", rps_target=100, duration_seconds=30),
    LoadPhase("soak", rps_target=150, duration_seconds=1800),  # 30 min
    LoadPhase("cooldown", rps_target=20, duration_seconds=30),
]

SCENARIOS: dict[str, list[LoadPhase]] = {
    "ramp-up": RAMP_UP_SCENARIO,
    "sustained": SUSTAINED_SCENARIO,
    "spike": SPIKE_SCENARIO,
    "soak": SOAK_SCENARIO,
}


# ── Service endpoint definitions ─────────────────────────────

SERVICE_ENDPOINTS: dict[str, list[dict[str, Any]]] = {
    "api-gateway": [
        {"method": "GET", "path": "/healthz"},
        {"method": "GET", "path": "/readyz"},
    ],
    "metrics-collector": [
        {"method": "GET", "path": "/healthz"},
        {"method": "POST", "path": "/api/v1/metrics", "body": {
            "source": "load-test",
            "metrics": [{"name": "cpu_usage", "value": 42.0, "unit": "percent"}],
        }},
    ],
    "anomaly-detector": [
        {"method": "GET", "path": "/healthz"},
    ],
    "healing-controller": [
        {"method": "GET", "path": "/healthz"},
        {"method": "GET", "path": "/api/v1/actions"},
    ],
    "notification-service": [
        {"method": "GET", "path": "/healthz"},
    ],
    "cost-optimizer": [
        {"method": "GET", "path": "/healthz"},
        {"method": "GET", "path": "/api/v1/report"},
        {"method": "GET", "path": "/api/v1/autoscaler/status"},
        {"method": "GET", "path": "/api/v1/capacity/report"},
        {"method": "GET", "path": "/api/v1/resources/recommendations"},
    ],
    "chaos-engine": [
        {"method": "GET", "path": "/healthz"},
    ],
}

SERVICE_PORTS: dict[str, int] = {
    "api-gateway": 8000,
    "metrics-collector": 8001,
    "anomaly-detector": 8002,
    "healing-controller": 8003,
    "notification-service": 8004,
    "cost-optimizer": 8005,
    "chaos-engine": 8006,
}


class LoadTester:
    """Runs multi-phase load tests with configurable patterns."""

    def __init__(self, base_url: str = "http://localhost") -> None:
        self.base_url = base_url.rstrip("/")

    async def run_scenario(
        self,
        scenario_name: str,
        target_path: str,
        port: int,
        method: str = "GET",
        body: dict | None = None,
        phases: list[LoadPhase] | None = None,
    ) -> LoadTestResult:
        """Execute a named load test scenario."""
        if phases is None:
            phases = SCENARIOS.get(scenario_name, RAMP_UP_SCENARIO)

        result = LoadTestResult(
            scenario_name=scenario_name,
            phases=phases,
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        overall_start = time.monotonic()

        for phase in phases:
            phase_result = await self._run_phase(
                phase=phase,
                url=f"{self.base_url}:{port}{target_path}",
                method=method,
                body=body,
            )
            result.phase_results.append(phase_result)

        result.total_duration_seconds = time.monotonic() - overall_start
        result.completed_at = datetime.now(timezone.utc).isoformat()
        return result

    async def run_full_suite(
        self,
        scenario_name: str = "ramp-up",
        services: list[str] | None = None,
    ) -> list[LoadTestResult]:
        """Run a scenario against all services' primary endpoints."""
        targets = services or list(SERVICE_PORTS.keys())
        results: list[LoadTestResult] = []

        for svc in targets:
            port = SERVICE_PORTS.get(svc)
            endpoints = SERVICE_ENDPOINTS.get(svc, [])
            if not port or not endpoints:
                continue

            ep = endpoints[0]  # Primary endpoint
            result = await self.run_scenario(
                scenario_name=f"{scenario_name}:{svc}",
                target_path=ep["path"],
                port=port,
                method=ep.get("method", "GET"),
                body=ep.get("body"),
            )
            results.append(result)

        return results

    async def _run_phase(
        self,
        phase: LoadPhase,
        url: str,
        method: str = "GET",
        body: dict | None = None,
    ) -> BenchmarkResult:
        """Run a single load phase with optional ramp."""
        result = BenchmarkResult(
            name=phase.name,
            target_url=url,
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        start = time.monotonic()
        elapsed = 0.0

        limits = httpx.Limits(
            max_connections=200,
            max_keepalive_connections=100,
        )

        async with httpx.AsyncClient(limits=limits, follow_redirects=True) as client:
            while elapsed < phase.duration_seconds:
                # Determine current RPS (handle ramp)
                if phase.ramp_seconds > 0 and elapsed < phase.ramp_seconds:
                    fraction = elapsed / phase.ramp_seconds
                    current_rps = max(1, int(phase.rps_target * fraction))
                else:
                    current_rps = phase.rps_target

                # Issue `current_rps` requests spaced over 1 second
                batch_tasks = []
                for _ in range(current_rps):
                    batch_tasks.append(
                        self._single_request(client, url, method, body, result),
                    )
                await asyncio.gather(*batch_tasks)

                # Wait remainder of the 1 second interval
                batch_elapsed = time.monotonic() - start - elapsed
                sleep_time = 1.0 - batch_elapsed
                if sleep_time > 0:
                    await asyncio.sleep(sleep_time)

                elapsed = time.monotonic() - start

        result.duration_seconds = time.monotonic() - start
        result.completed_at = datetime.now(timezone.utc).isoformat()
        return result

    @staticmethod
    async def _single_request(
        client: httpx.AsyncClient,
        url: str,
        method: str,
        body: dict | None,
        result: BenchmarkResult,
    ) -> None:
        req_start = time.monotonic()
        try:
            if method == "GET":
                resp = await client.get(url, timeout=30.0)
            else:
                resp = await client.post(url, json=body, timeout=30.0)
            elapsed_ms = (time.monotonic() - req_start) * 1000
            result.total_requests += 1
            result.latencies_ms.append(elapsed_ms)
            if 200 <= resp.status_code < 400:
                result.successful_requests += 1
            else:
                result.failed_requests += 1
                result.errors.append(f"HTTP {resp.status_code}")
        except Exception as exc:
            elapsed_ms = (time.monotonic() - req_start) * 1000
            result.total_requests += 1
            result.failed_requests += 1
            result.latencies_ms.append(elapsed_ms)
            result.errors.append(str(exc)[:120])

    @staticmethod
    def generate_report(
        test_results: list[LoadTestResult], output_path: str | None = None,
    ) -> dict[str, Any]:
        """Generate a comprehensive load test report."""
        report = {
            "report_generated": datetime.now(timezone.utc).isoformat(),
            "summary": {
                "total_scenarios": len(test_results),
                "total_requests": sum(r.total_requests for r in test_results),
                "overall_success_rate": round(
                    statistics.mean(r.overall_success_rate for r in test_results) if test_results else 0,
                    4,
                ),
                "overall_p99_ms": round(
                    max((r.overall_p99_ms for r in test_results), default=0), 2,
                ),
            },
            "scenarios": [r.to_dict() for r in test_results],
        }

        if output_path:
            Path(output_path).parent.mkdir(parents=True, exist_ok=True)
            Path(output_path).write_text(
                json.dumps(report, indent=2, default=str), encoding="utf-8",
            )

        return report


async def main() -> None:
    """CLI entrypoint for load testing."""
    import argparse

    parser = argparse.ArgumentParser(description="Load Testing Suite")
    parser.add_argument(
        "--scenario", choices=list(SCENARIOS.keys()), default="ramp-up",
        help="Load test scenario to run",
    )
    parser.add_argument("--service", type=str, default=None, help="Specific service to test")
    parser.add_argument("--output", type=str, default="reports/load-test-report.json")
    args = parser.parse_args()

    tester = LoadTester()
    services = [args.service] if args.service else None

    print(f"Running load test scenario: {args.scenario}")
    results = await tester.run_full_suite(args.scenario, services)

    report = LoadTester.generate_report(results, args.output)

    print(f"\n{'='*60}")
    print(f"  LOAD TEST REPORT — {args.scenario}")
    print(f"{'='*60}")
    print(f"  Total scenarios: {report['summary']['total_scenarios']}")
    print(f"  Total requests:  {report['summary']['total_requests']}")
    print(f"  Success rate:    {report['summary']['overall_success_rate']:.2%}")
    print(f"  Overall p99:     {report['summary']['overall_p99_ms']:.1f} ms")
    print(f"{'='*60}\n")

    for res in results:
        status = "PASS" if res.overall_success_rate > 0.99 else "FAIL"
        print(
            f"  [{status}] {res.scenario_name:<30} "
            f"reqs={res.total_requests:>6}  "
            f"ok={res.overall_success_rate:.2%}  "
            f"p99={res.overall_p99_ms:>8.1f}ms "
            f"dur={res.total_duration_seconds:.1f}s"
        )

    if args.output:
        print(f"\n  Report saved to: {args.output}")


if __name__ == "__main__":
    asyncio.run(main())
