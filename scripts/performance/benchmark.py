"""Performance Benchmark Suite — measures baseline and regression performance."""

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


@dataclass
class BenchmarkResult:
    """Result of a single benchmark run."""
    name: str
    target_url: str
    total_requests: int = 0
    successful_requests: int = 0
    failed_requests: int = 0
    latencies_ms: list[float] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    started_at: str = ""
    completed_at: str = ""
    duration_seconds: float = 0.0

    @property
    def success_rate(self) -> float:
        return self.successful_requests / max(self.total_requests, 1)

    @property
    def p50_ms(self) -> float:
        return self._percentile(50)

    @property
    def p95_ms(self) -> float:
        return self._percentile(95)

    @property
    def p99_ms(self) -> float:
        return self._percentile(99)

    @property
    def mean_ms(self) -> float:
        return statistics.mean(self.latencies_ms) if self.latencies_ms else 0

    @property
    def rps(self) -> float:
        return self.total_requests / max(self.duration_seconds, 0.001)

    def _percentile(self, p: int) -> float:
        if not self.latencies_ms:
            return 0.0
        sorted_lat = sorted(self.latencies_ms)
        idx = int(len(sorted_lat) * p / 100)
        return sorted_lat[min(idx, len(sorted_lat) - 1)]

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "target_url": self.target_url,
            "total_requests": self.total_requests,
            "successful_requests": self.successful_requests,
            "failed_requests": self.failed_requests,
            "success_rate": round(self.success_rate, 4),
            "latency_ms": {
                "mean": round(self.mean_ms, 2),
                "p50": round(self.p50_ms, 2),
                "p95": round(self.p95_ms, 2),
                "p99": round(self.p99_ms, 2),
                "min": round(min(self.latencies_ms), 2) if self.latencies_ms else 0,
                "max": round(max(self.latencies_ms), 2) if self.latencies_ms else 0,
            },
            "requests_per_second": round(self.rps, 2),
            "duration_seconds": round(self.duration_seconds, 2),
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "errors": self.errors[:10],  # Limit error samples
        }


# ── SLA Thresholds ───────────────────────────────────────────

SLA_THRESHOLDS: dict[str, dict[str, float]] = {
    "api-gateway": {"p99_ms": 200, "success_rate": 0.999, "rps_min": 500},
    "metrics-collector": {"p99_ms": 150, "success_rate": 0.999, "rps_min": 1000},
    "anomaly-detector": {"p99_ms": 500, "success_rate": 0.995, "rps_min": 200},
    "healing-controller": {"p99_ms": 300, "success_rate": 0.999, "rps_min": 100},
    "notification-service": {"p99_ms": 250, "success_rate": 0.995, "rps_min": 200},
    "cost-optimizer": {"p99_ms": 1000, "success_rate": 0.99, "rps_min": 50},
    "chaos-engine": {"p99_ms": 500, "success_rate": 0.99, "rps_min": 50},
}


class PerformanceBenchmark:
    """Runs HTTP-based performance benchmarks against service endpoints."""

    def __init__(
        self,
        base_url: str = "http://localhost",
        concurrency: int = 50,
        total_requests: int = 1000,
        timeout_seconds: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.concurrency = concurrency
        self.total_requests = total_requests
        self.timeout = timeout_seconds

    async def run_benchmark(
        self,
        name: str,
        path: str,
        method: str = "GET",
        body: dict | None = None,
        headers: dict[str, str] | None = None,
    ) -> BenchmarkResult:
        """Run a benchmark against a single endpoint."""
        url = f"{self.base_url}{path}"
        result = BenchmarkResult(
            name=name,
            target_url=url,
            started_at=datetime.now(timezone.utc).isoformat(),
        )

        sem = asyncio.Semaphore(self.concurrency)
        start = time.monotonic()

        async def _single_request(client: httpx.AsyncClient) -> None:
            async with sem:
                req_start = time.monotonic()
                try:
                    if method == "GET":
                        resp = await client.get(url, headers=headers, timeout=self.timeout)
                    else:
                        resp = await client.post(
                            url, json=body, headers=headers, timeout=self.timeout,
                        )
                    elapsed = (time.monotonic() - req_start) * 1000
                    result.total_requests += 1
                    result.latencies_ms.append(elapsed)
                    if 200 <= resp.status_code < 400:
                        result.successful_requests += 1
                    else:
                        result.failed_requests += 1
                        result.errors.append(f"HTTP {resp.status_code}")
                except Exception as exc:
                    elapsed = (time.monotonic() - req_start) * 1000
                    result.total_requests += 1
                    result.failed_requests += 1
                    result.latencies_ms.append(elapsed)
                    result.errors.append(str(exc)[:120])

        limits = httpx.Limits(
            max_connections=self.concurrency,
            max_keepalive_connections=self.concurrency,
        )
        async with httpx.AsyncClient(limits=limits, follow_redirects=True) as client:
            tasks = [_single_request(client) for _ in range(self.total_requests)]
            await asyncio.gather(*tasks)

        result.duration_seconds = time.monotonic() - start
        result.completed_at = datetime.now(timezone.utc).isoformat()
        return result

    async def run_service_suite(self, services: dict[str, int] | None = None) -> list[BenchmarkResult]:
        """Run benchmarks against all services."""
        if services is None:
            services = {
                "api-gateway": 8000,
                "metrics-collector": 8001,
                "anomaly-detector": 8002,
                "healing-controller": 8003,
                "notification-service": 8004,
                "cost-optimizer": 8005,
                "chaos-engine": 8006,
            }

        results: list[BenchmarkResult] = []

        for svc_name, port in services.items():
            bench = PerformanceBenchmark(
                base_url=f"http://localhost:{port}",
                concurrency=self.concurrency,
                total_requests=self.total_requests,
                timeout_seconds=self.timeout,
            )
            # Health endpoint benchmark
            r = await bench.run_benchmark(
                name=f"{svc_name}-health",
                path="/healthz",
            )
            results.append(r)

            # Readiness endpoint benchmark
            r = await bench.run_benchmark(
                name=f"{svc_name}-readiness",
                path="/readyz",
            )
            results.append(r)

        return results

    @staticmethod
    def check_sla(result: BenchmarkResult) -> dict[str, Any]:
        """Check benchmark result against SLA thresholds."""
        svc_name = result.name.split("-health")[0].split("-readiness")[0]
        thresholds = SLA_THRESHOLDS.get(svc_name)
        if not thresholds:
            return {"service": svc_name, "status": "no_sla_defined"}

        violations: list[str] = []
        if result.p99_ms > thresholds["p99_ms"]:
            violations.append(
                f"p99 latency {result.p99_ms:.0f}ms > {thresholds['p99_ms']}ms"
            )
        if result.success_rate < thresholds["success_rate"]:
            violations.append(
                f"success rate {result.success_rate:.4f} < {thresholds['success_rate']}"
            )
        if result.rps < thresholds["rps_min"]:
            violations.append(
                f"RPS {result.rps:.0f} < {thresholds['rps_min']}"
            )

        return {
            "service": svc_name,
            "benchmark": result.name,
            "status": "pass" if not violations else "fail",
            "violations": violations,
            "metrics": {
                "p99_ms": round(result.p99_ms, 2),
                "success_rate": round(result.success_rate, 4),
                "rps": round(result.rps, 2),
            },
        }

    @staticmethod
    def generate_report(
        results: list[BenchmarkResult],
        output_path: str | None = None,
    ) -> dict[str, Any]:
        """Generate a complete benchmark report."""
        sla_checks = [PerformanceBenchmark.check_sla(r) for r in results]
        failures = [c for c in sla_checks if c["status"] == "fail"]

        report = {
            "report_generated": datetime.now(timezone.utc).isoformat(),
            "summary": {
                "total_benchmarks": len(results),
                "sla_pass": len(sla_checks) - len(failures),
                "sla_fail": len(failures),
                "overall_status": "pass" if not failures else "fail",
            },
            "benchmarks": [r.to_dict() for r in results],
            "sla_checks": sla_checks,
        }

        if output_path:
            Path(output_path).parent.mkdir(parents=True, exist_ok=True)
            Path(output_path).write_text(
                json.dumps(report, indent=2), encoding="utf-8",
            )

        return report


async def main() -> None:
    """CLI entrypoint for running benchmarks."""
    import argparse

    parser = argparse.ArgumentParser(description="Performance Benchmark Suite")
    parser.add_argument("--concurrency", type=int, default=50)
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--output", type=str, default="reports/benchmark-report.json")
    args = parser.parse_args()

    bench = PerformanceBenchmark(
        concurrency=args.concurrency,
        total_requests=args.requests,
        timeout_seconds=args.timeout,
    )

    print(f"Running benchmarks: {args.requests} requests, {args.concurrency} concurrency")
    results = await bench.run_service_suite()

    report = PerformanceBenchmark.generate_report(results, args.output)

    print(f"\n{'='*60}")
    print(f"  BENCHMARK REPORT — {report['summary']['total_benchmarks']} tests")
    print(f"{'='*60}")
    print(f"  Status: {report['summary']['overall_status'].upper()}")
    print(f"  SLA Pass: {report['summary']['sla_pass']}")
    print(f"  SLA Fail: {report['summary']['sla_fail']}")
    print(f"{'='*60}\n")

    for r in results:
        status = "✓" if PerformanceBenchmark.check_sla(r)["status"] == "pass" else "✗"
        print(f"  {status} {r.name:<35} p99={r.p99_ms:>8.1f}ms  rps={r.rps:>8.1f}  ok={r.success_rate:.2%}")

    if report["summary"]["sla_fail"] > 0:
        print(f"\n  FAILURES:")
        for f in [c for c in report["sla_checks"] if c["status"] == "fail"]:
            for v in f["violations"]:
                print(f"    ✗ {f['benchmark']}: {v}")

    print(f"\n  Report saved to: {args.output}")


if __name__ == "__main__":
    asyncio.run(main())
