#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# Performance Benchmark Orchestrator
# Runs HTTP service benchmarks + Kafka throughput benchmarks
# ─────────────────────────────────────────────────────────────
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
REPORTS_DIR="$ROOT_DIR/reports"
TIMESTAMP=$(date +%Y%m%d_%H%M%S)

# Defaults
CONCURRENCY=${CONCURRENCY:-50}
REQUESTS=${REQUESTS:-1000}
KAFKA_MESSAGES=${KAFKA_MESSAGES:-10000}
KAFKA_MSG_SIZE=${KAFKA_MSG_SIZE:-1024}
TIMEOUT=${TIMEOUT:-30}

usage() {
    echo "Usage: $0 [options]"
    echo ""
    echo "Options:"
    echo "  --concurrency N     HTTP benchmark concurrency (default: 50)"
    echo "  --requests N        HTTP requests per endpoint (default: 1000)"
    echo "  --kafka-messages N  Kafka messages to benchmark (default: 10000)"
    echo "  --kafka-msg-size N  Kafka message size in bytes (default: 1024)"
    echo "  --http-only         Run only HTTP benchmarks"
    echo "  --kafka-only        Run only Kafka benchmarks"
    echo "  -h, --help          Show this help"
    exit 0
}

RUN_HTTP=true
RUN_KAFKA=true

while [[ $# -gt 0 ]]; do
    case $1 in
        --concurrency) CONCURRENCY="$2"; shift 2 ;;
        --requests) REQUESTS="$2"; shift 2 ;;
        --kafka-messages) KAFKA_MESSAGES="$2"; shift 2 ;;
        --kafka-msg-size) KAFKA_MSG_SIZE="$2"; shift 2 ;;
        --http-only) RUN_KAFKA=false; shift ;;
        --kafka-only) RUN_HTTP=false; shift ;;
        -h|--help) usage ;;
        *) echo "Unknown option: $1"; usage ;;
    esac
done

mkdir -p "$REPORTS_DIR"

echo "============================================================"
echo "  Self-Healing Infrastructure — Performance Benchmarks"
echo "  Timestamp: $TIMESTAMP"
echo "============================================================"
echo ""

EXIT_CODE=0

if $RUN_HTTP; then
    echo "▶ Running HTTP service benchmarks..."
    echo "  Concurrency: $CONCURRENCY | Requests: $REQUESTS"
    echo ""
    python3 "$SCRIPT_DIR/benchmark.py" \
        --concurrency "$CONCURRENCY" \
        --requests "$REQUESTS" \
        --timeout "$TIMEOUT" \
        --output "$REPORTS_DIR/http-benchmark-${TIMESTAMP}.json" \
    || EXIT_CODE=1
    echo ""
fi

if $RUN_KAFKA; then
    echo "▶ Running Kafka benchmarks..."
    echo "  Messages: $KAFKA_MESSAGES | Size: ${KAFKA_MSG_SIZE}B"
    echo ""
    python3 "$SCRIPT_DIR/benchmark_kafka.py" \
        --messages "$KAFKA_MESSAGES" \
        --message-size "$KAFKA_MSG_SIZE" \
        --output "$REPORTS_DIR/kafka-benchmark-${TIMESTAMP}.json" \
    || EXIT_CODE=1
    echo ""
fi

echo "============================================================"
echo "  Reports saved to: $REPORTS_DIR/"
ls -la "$REPORTS_DIR/"*benchmark*"$TIMESTAMP"* 2>/dev/null || true
echo "============================================================"

exit $EXIT_CODE
