# ADR-002: Use Apache Kafka (MSK) for Event Streaming

**Date:** 2026-04-18  
**Status:** Accepted  
**Deciders:** Platform Engineering Team  

## Context

The system requires an event streaming platform for:
- Passing metrics from collectors to anomaly detectors
- Publishing anomaly events to the healing controller
- Distributing notifications
- Archiving events for ML model retraining

Candidates: Apache Kafka (MSK), Amazon SQS/SNS, Amazon Kinesis, RabbitMQ.

## Decision

**Use Amazon MSK (Managed Kafka).**

## Rationale

1. **Replay capability:** ML model retraining requires replaying historical metric streams. Kafka retains messages for configurable durations. SQS deletes after consumption.

2. **Ordering guarantees:** Time-series anomaly detection requires ordered events. Kafka guarantees per-partition ordering.

3. **Multiple consumers:** Anomaly detector, archiver, and feedback processor all consume `metrics.raw`. Kafka consumer groups handle this natively. SQS would need N separate queues with fan-out.

4. **Throughput:** At scale, metrics volume can reach millions of events/second. Kafka handles this; SQS throttles at ~3000 msg/s per queue (FIFO).

5. **Stream processing:** Future integration with Kafka Streams or Flink for real-time aggregation.

## Trade-offs

- **Cost:** MSK is ~$540/mo for 3 brokers vs. SQS pay-per-message. At our volume (>100M msgs/day), MSK is cheaper.
- **Operational complexity:** Higher than SQS. Mitigated by using MSK (managed) rather than self-hosted.
- **Client complexity:** Kafka client configuration (consumer groups, offsets, rebalancing) is harder than SQS polling.

## Consequences

- All inter-service communication goes through Kafka topics
- Must monitor Kafka consumer lag as a key health metric
- Need dead-letter topic strategy for poison messages
- Kafka Connect may be used for S3 archival in future
