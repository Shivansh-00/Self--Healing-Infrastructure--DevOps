"""Kafka throughput and latency benchmarks."""

from __future__ import annotations

import asyncio
import json
import statistics
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException


@dataclass
class KafkaBenchmarkResult:
    """Result of a Kafka benchmark run."""
    name: str
    topic: str
    total_messages: int = 0
    successful: int = 0
    failed: int = 0
    latencies_ms: list[float] = field(default_factory=list)
    throughput_msg_sec: float = 0.0
    throughput_mb_sec: float = 0.0
    duration_seconds: float = 0.0
    message_size_bytes: int = 0
    started_at: str = ""
    completed_at: str = ""

    @property
    def p50_ms(self) -> float:
        return _percentile(self.latencies_ms, 50)

    @property
    def p95_ms(self) -> float:
        return _percentile(self.latencies_ms, 95)

    @property
    def p99_ms(self) -> float:
        return _percentile(self.latencies_ms, 99)

    def to_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "topic": self.topic,
            "total_messages": self.total_messages,
            "successful": self.successful,
            "failed": self.failed,
            "latency_ms": {
                "p50": round(self.p50_ms, 2),
                "p95": round(self.p95_ms, 2),
                "p99": round(self.p99_ms, 2),
                "mean": round(statistics.mean(self.latencies_ms), 2) if self.latencies_ms else 0,
            },
            "throughput": {
                "messages_per_second": round(self.throughput_msg_sec, 2),
                "mb_per_second": round(self.throughput_mb_sec, 4),
            },
            "message_size_bytes": self.message_size_bytes,
            "duration_seconds": round(self.duration_seconds, 2),
            "started_at": self.started_at,
            "completed_at": self.completed_at,
        }


def _percentile(data: list[float], p: int) -> float:
    if not data:
        return 0.0
    s = sorted(data)
    idx = int(len(s) * p / 100)
    return s[min(idx, len(s) - 1)]


# ── Kafka SLA Thresholds ─────────────────────────────────────

KAFKA_SLAS = {
    "produce": {"p99_ms": 50, "throughput_min_msg_sec": 5000},
    "consume": {"p99_ms": 100, "throughput_min_msg_sec": 3000},
    "e2e": {"p99_ms": 200},
}


class KafkaBenchmark:
    """Kafka produce/consume throughput and latency benchmarks."""

    def __init__(
        self,
        bootstrap_servers: str = "localhost:9092",
        num_messages: int = 10000,
        message_size: int = 1024,
        batch_size: int = 16384,
        linger_ms: int = 5,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.num_messages = num_messages
        self.message_size = message_size
        self.batch_size = batch_size
        self.linger_ms = linger_ms

    def _create_producer(self) -> Producer:
        return Producer({
            "bootstrap.servers": self.bootstrap_servers,
            "batch.size": self.batch_size,
            "linger.ms": self.linger_ms,
            "acks": "all",
            "compression.type": "lz4",
            "retries": 3,
        })

    def _create_consumer(self, group_id: str) -> Consumer:
        return Consumer({
            "bootstrap.servers": self.bootstrap_servers,
            "group.id": group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "fetch.min.bytes": 1,
            "max.poll.interval.ms": 60000,
        })

    def _generate_payload(self) -> bytes:
        """Generate a benchmark payload of configured size."""
        base = {
            "benchmark_id": str(uuid.uuid4()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "kafka-benchmark",
        }
        payload = json.dumps(base).encode("utf-8")
        if len(payload) < self.message_size:
            payload += b"x" * (self.message_size - len(payload))
        return payload[:self.message_size]

    def benchmark_produce(self, topic: str = "benchmark.produce") -> KafkaBenchmarkResult:
        """Benchmark Kafka producer throughput."""
        result = KafkaBenchmarkResult(
            name="kafka-produce",
            topic=topic,
            message_size_bytes=self.message_size,
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        producer = self._create_producer()
        payload = self._generate_payload()
        delivery_latencies: list[float] = []

        produced = 0
        failed = 0
        delivery_events: list[float] = []

        def _on_delivery(err, msg, send_time=None):
            nonlocal produced, failed
            if err:
                failed += 1
            else:
                produced += 1
                if send_time is not None:
                    delivery_events.append((time.monotonic() - send_time) * 1000)

        start = time.monotonic()
        for i in range(self.num_messages):
            send_time = time.monotonic()
            try:
                producer.produce(
                    topic,
                    value=payload,
                    key=str(i).encode(),
                    callback=lambda err, msg, st=send_time: _on_delivery(err, msg, st),
                )
                if i % 1000 == 0:
                    producer.poll(0)
            except KafkaException:
                failed += 1

        producer.flush(timeout=30)
        duration = time.monotonic() - start

        result.total_messages = self.num_messages
        result.successful = produced
        result.failed = failed
        result.latencies_ms = delivery_events
        result.duration_seconds = duration
        result.throughput_msg_sec = produced / max(duration, 0.001)
        result.throughput_mb_sec = (produced * self.message_size) / (max(duration, 0.001) * 1024 * 1024)
        result.completed_at = datetime.now(timezone.utc).isoformat()
        return result

    def benchmark_consume(
        self, topic: str = "benchmark.produce", timeout_seconds: float = 30.0,
    ) -> KafkaBenchmarkResult:
        """Benchmark Kafka consumer throughput."""
        result = KafkaBenchmarkResult(
            name="kafka-consume",
            topic=topic,
            message_size_bytes=self.message_size,
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        group_id = f"bench-consumer-{uuid.uuid4().hex[:8]}"
        consumer = self._create_consumer(group_id)
        consumer.subscribe([topic])

        consumed = 0
        failed = 0
        latencies: list[float] = []
        start = time.monotonic()
        deadline = start + timeout_seconds

        try:
            while time.monotonic() < deadline and consumed < self.num_messages:
                msg_start = time.monotonic()
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    failed += 1
                    continue
                elapsed = (time.monotonic() - msg_start) * 1000
                latencies.append(elapsed)
                consumed += 1
        finally:
            consumer.close()

        duration = time.monotonic() - start
        result.total_messages = consumed + failed
        result.successful = consumed
        result.failed = failed
        result.latencies_ms = latencies
        result.duration_seconds = duration
        result.throughput_msg_sec = consumed / max(duration, 0.001)
        result.throughput_mb_sec = (consumed * self.message_size) / (max(duration, 0.001) * 1024 * 1024)
        result.completed_at = datetime.now(timezone.utc).isoformat()
        return result

    def benchmark_end_to_end(
        self, topic: str = "benchmark.e2e",
    ) -> KafkaBenchmarkResult:
        """Measure end-to-end produce→consume latency."""
        result = KafkaBenchmarkResult(
            name="kafka-e2e",
            topic=topic,
            message_size_bytes=self.message_size,
            started_at=datetime.now(timezone.utc).isoformat(),
        )
        producer = self._create_producer()
        group_id = f"bench-e2e-{uuid.uuid4().hex[:8]}"
        consumer = self._create_consumer(group_id)
        consumer.subscribe([topic])

        # Allow consumer to join group
        for _ in range(10):
            consumer.poll(0.5)

        latencies: list[float] = []
        num_e2e = min(self.num_messages, 500)  # Limit for e2e tests
        successful = 0
        failed = 0

        for i in range(num_e2e):
            ts_bytes = str(time.monotonic()).encode()
            send_start = time.monotonic()
            producer.produce(topic, value=ts_bytes, key=str(i).encode())
            producer.flush(timeout=5)

            msg = consumer.poll(timeout=5.0)
            if msg and not msg.error():
                e2e_latency = (time.monotonic() - send_start) * 1000
                latencies.append(e2e_latency)
                successful += 1
            else:
                failed += 1

        consumer.close()
        duration = sum(latencies) / 1000 if latencies else 0

        result.total_messages = num_e2e
        result.successful = successful
        result.failed = failed
        result.latencies_ms = latencies
        result.duration_seconds = duration
        result.throughput_msg_sec = successful / max(duration, 0.001)
        result.completed_at = datetime.now(timezone.utc).isoformat()
        return result

    def check_sla(self, result: KafkaBenchmarkResult) -> dict[str, Any]:
        """Check Kafka benchmark against SLA thresholds."""
        bench_type = result.name.replace("kafka-", "")
        thresholds = KAFKA_SLAS.get(bench_type, {})
        if not thresholds:
            return {"benchmark": result.name, "status": "no_sla_defined"}

        violations: list[str] = []
        if "p99_ms" in thresholds and result.p99_ms > thresholds["p99_ms"]:
            violations.append(f"p99 {result.p99_ms:.0f}ms > {thresholds['p99_ms']}ms")
        if "throughput_min_msg_sec" in thresholds and result.throughput_msg_sec < thresholds["throughput_min_msg_sec"]:
            violations.append(
                f"throughput {result.throughput_msg_sec:.0f} msg/s < {thresholds['throughput_min_msg_sec']} msg/s"
            )

        return {
            "benchmark": result.name,
            "status": "pass" if not violations else "fail",
            "violations": violations,
        }


def run_all(
    bootstrap_servers: str = "localhost:9092",
    num_messages: int = 10000,
    message_size: int = 1024,
    output_path: str | None = None,
) -> dict[str, Any]:
    """Run all Kafka benchmarks and return report."""
    bench = KafkaBenchmark(
        bootstrap_servers=bootstrap_servers,
        num_messages=num_messages,
        message_size=message_size,
    )

    print(f"Running Kafka benchmarks: {num_messages} messages, {message_size}B each")

    print("  → Producer benchmark...")
    produce_result = bench.benchmark_produce()

    print("  → Consumer benchmark...")
    consume_result = bench.benchmark_consume()

    print("  → End-to-end benchmark...")
    e2e_result = bench.benchmark_end_to_end()

    results = [produce_result, consume_result, e2e_result]
    sla_checks = [bench.check_sla(r) for r in results]
    failures = [c for c in sla_checks if c["status"] == "fail"]

    report = {
        "report_generated": datetime.now(timezone.utc).isoformat(),
        "config": {
            "bootstrap_servers": bootstrap_servers,
            "num_messages": num_messages,
            "message_size_bytes": message_size,
        },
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
        Path(output_path).write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(f"\n{'='*60}")
    print(f"  KAFKA BENCHMARK REPORT")
    print(f"{'='*60}")
    for r in results:
        status = "✓" if bench.check_sla(r)["status"] != "fail" else "✗"
        print(
            f"  {status} {r.name:<20} p99={r.p99_ms:>8.1f}ms  "
            f"throughput={r.throughput_msg_sec:>10.0f} msg/s  "
            f"{r.throughput_mb_sec:>6.2f} MB/s"
        )
    print(f"{'='*60}")

    return report


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Kafka Benchmark Suite")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--messages", type=int, default=10000)
    parser.add_argument("--message-size", type=int, default=1024)
    parser.add_argument("--output", default="reports/kafka-benchmark-report.json")
    args = parser.parse_args()

    run_all(
        bootstrap_servers=args.bootstrap_servers,
        num_messages=args.messages,
        message_size=args.message_size,
        output_path=args.output,
    )
