# Component Specifications

## Overview

This document specifies the contract for each microservice — inputs, outputs, APIs, resource requirements, and SLOs.

---

## 1. API Gateway

| Property | Value |
|----------|-------|
| **Language** | Python 3.12 |
| **Framework** | FastAPI 0.115+ |
| **Port** | 8000 |
| **Protocol** | HTTP/2, REST |
| **Auth** | JWT (RS256, Vault-issued) |
| **Replicas** | 3 (min) — 10 (max) |
| **CPU Request/Limit** | 250m / 1000m |
| **Memory Request/Limit** | 256Mi / 512Mi |
| **HPA Metric** | CPU 70%, RPS 500/pod |
| **Health Check** | GET /healthz (liveness), GET /readyz (readiness) |
| **Startup Probe** | GET /healthz, initialDelay=5s, period=5s, failure=6 |

### API Contract

```yaml
openapi: "3.1.0"
paths:
  /api/v1/health:
    get:
      summary: System health aggregate
      responses:
        200: { status: healthy/degraded/unhealthy, components: {} }

  /api/v1/anomalies:
    get:
      parameters:
        - name: page, in: query, type: integer, default: 1
        - name: page_size, in: query, type: integer, default: 50, max: 200
        - name: severity, in: query, type: string, enum: [critical, warning, info]
        - name: since, in: query, type: string, format: date-time
      responses:
        200: { items: [], total: int, page: int }

  /api/v1/actions:
    get:
      summary: Healing action audit log
      responses:
        200: { items: [], total: int }

  /api/v1/policies:
    post:
      summary: Create or update healing policy
      requestBody:
        content:
          application/json:
            schema: HealingPolicySpec
      responses:
        201: { id: string, status: "created" }
        409: { error: "policy already exists" }

  /api/v1/actions/execute:
    post:
      summary: Manual action trigger (admin only)
      security: [{ jwt: ["admin"] }]
      requestBody:
        content:
          application/json:
            schema: { action_type: string, target: string, params: object }
      responses:
        202: { action_id: string, status: "queued" }
```

### Dependencies
- PostgreSQL (read/write)
- Redis (rate limiting, session cache)
- Kafka (publish manual actions)
- Vault (JWT validation keys)

---

## 2. Metrics Collector

| Property | Value |
|----------|-------|
| **Language** | Python 3.12 |
| **Framework** | FastAPI (lightweight, async) |
| **Port** | 8001 |
| **Replicas** | 3 (fixed — one per partition group) |
| **CPU Request/Limit** | 500m / 2000m |
| **Memory Request/Limit** | 512Mi / 1Gi |
| **HPA** | Disabled (fixed replicas with partition assignment) |

### Input Sources

| Source | Method | Interval |
|--------|--------|----------|
| Prometheus | PromQL HTTP API | 15s |
| CloudWatch | boto3 `get_metric_data` | 60s |
| OpenTelemetry | OTLP gRPC receiver | streaming |
| Custom apps | Push to `/api/v1/metrics/push` | on-demand |

### Output Format (Kafka message)

```json
{
  "timestamp": "2026-04-18T10:30:15.000Z",
  "source": "prometheus",
  "metric_name": "http_request_duration_seconds",
  "labels": {
    "service": "api-gateway",
    "method": "GET",
    "path": "/api/v1/health",
    "status_code": "200"
  },
  "value": 0.045,
  "metric_type": "histogram",
  "unit": "seconds"
}
```

### Kafka Topic Configuration

| Property | Value |
|----------|-------|
| Topic | `metrics.raw` |
| Partitions | 12 |
| Replication Factor | 3 |
| Retention | 7 days |
| Compression | lz4 |
| Key | `{source}:{metric_name}:{service}` |

---

## 3. Anomaly Detector

| Property | Value |
|----------|-------|
| **Language** | Python 3.12 |
| **Framework** | FastAPI + background consumers |
| **Port** | 8002 |
| **Replicas** | 2 (min) — 5 (max) |
| **CPU Request/Limit** | 1000m / 4000m |
| **Memory Request/Limit** | 2Gi / 4Gi |
| **GPU** | Optional (nvidia.com/gpu: 1 for LSTM node group) |
| **HPA Metric** | Kafka consumer lag, CPU 60% |

### Models

#### Isolation Forest (Real-Time)
- **Input:** Single metric data point with context (last 10 values)
- **Output:** Anomaly score (0.0–1.0), is_anomaly boolean
- **Threshold:** Configurable per metric (default: 0.7)
- **Latency SLO:** P99 < 5ms
- **Model size:** ~2MB serialized (joblib)
- **Retraining:** Weekly, or on-demand via API

#### LSTM Autoencoder (Predictive)
- **Input:** Time window (60 data points = 15 min at 15s intervals)
- **Output:** Reconstruction error, predicted_failure boolean, predicted_time
- **Threshold:** Dynamic (mean + 3σ of reconstruction error)
- **Latency SLO:** P99 < 200ms
- **Model size:** ~50MB (TensorFlow SavedModel)
- **Retraining:** Daily with rolling 30-day window

### Anomaly Event Schema (Kafka output)

```json
{
  "event_id": "uuid-v4",
  "timestamp": "2026-04-18T10:30:45.000Z",
  "anomaly_type": "HIGH_ERROR_RATE",
  "severity": "critical",
  "source_metric": "http_errors_total",
  "target_service": "payment-service",
  "target_namespace": "production",
  "detection_model": "isolation_forest_v3",
  "confidence": 0.92,
  "current_value": 0.072,
  "expected_range": { "min": 0.001, "max": 0.03 },
  "context": {
    "last_10_values": [0.01, 0.012, 0.015, 0.02, 0.035, 0.04, 0.052, 0.061, 0.068, 0.072],
    "related_metrics": {
      "latency_p99": 2.3,
      "active_connections": 1450
    }
  },
  "prediction": {
    "will_breach_slo": true,
    "estimated_time_to_breach": "PT8M30S"
  }
}
```

---

## 4. Healing Controller

| Property | Value |
|----------|-------|
| **Language** | Python 3.12 |
| **Framework** | kopf (Kubernetes Operator Framework) |
| **Port** | 8003 (metrics/health only) |
| **Replicas** | 2 (active/passive with leader election) |
| **CPU Request/Limit** | 500m / 2000m |
| **Memory Request/Limit** | 512Mi / 1Gi |

### Custom Resource Definition

```yaml
apiVersion: healing.selfhealing.io/v1alpha1
kind: HealingPolicy
metadata:
  name: high-error-rate-rollback
  namespace: production
spec:
  description: "Rollback deployment if error rate exceeds threshold"
  enabled: true
  priority: 100          # Lower = higher priority
  dryRun: false
  
  trigger:
    anomalyType: HIGH_ERROR_RATE
    severity: [critical, warning]
    targetServices: ["*"]   # Apply to all services
    minConfidence: 0.8
  
  conditions:
    - metric: error_rate
      operator: ">"
      value: 0.05
      duration: "2m"       # Must persist for 2 minutes
  
  action:
    type: rollback
    params:
      revisions: 1          # Rollback 1 revision
      waitForReady: true
      readyTimeout: "5m"
  
  safety:
    maxActionsPerHour: 3
    cooldownPeriod: "10m"
    blastRadiusPercent: 25  # Max 25% of pods affected
    requireApproval: false  # true = Slack approval needed
  
  rollback:
    enabled: true
    healthCheckDuration: "5m"
    healthMetric: error_rate
    healthThreshold: 0.03
```

### Action Types

| Action | K8s API Call | Undo Action |
|--------|-------------|-------------|
| `restart_pod` | DELETE pod | None (K8s recreates) |
| `rollback` | PATCH deployment revision | PATCH to original revision |
| `scale_up` | PATCH HPA minReplicas | PATCH back to original |
| `scale_down` | PATCH HPA minReplicas | PATCH back to original |
| `drain_node` | cordon + evict pods | uncordon |
| `toggle_feature` | PATCH ConfigMap | PATCH back |
| `notify` | N/A (Kafka publish) | N/A |

---

## 5. Notification Service

| Property | Value |
|----------|-------|
| **Language** | Python 3.12 |
| **Framework** | FastAPI |
| **Port** | 8004 |
| **Replicas** | 2 |
| **CPU/Memory** | 250m–500m / 256Mi–512Mi |

### Routing Rules

```yaml
routes:
  - severity: critical
    channels: [pagerduty, slack]
    template: critical_alert
    dedup_window: 5m
    
  - severity: warning
    channels: [slack]
    template: warning_alert
    dedup_window: 15m
    
  - severity: info
    channels: [email]
    template: info_digest
    batch_window: 1h
```

---

## 6. Cost Optimizer

| Property | Value |
|----------|-------|
| **Language** | Python 3.12 |
| **Framework** | FastAPI |
| **Port** | 8005 |
| **Replicas** | 1 (singleton, CronJob for analysis) |
| **Schedule** | Daily 02:00 UTC |

### Capabilities

| Check | Threshold | Action |
|-------|-----------|--------|
| Idle EC2 instances | CPU < 5% for 7 days | Recommend termination |
| Oversized RDS | CPU < 20% avg | Recommend downsize |
| Unattached EBS volumes | No attachments for 30 days | Recommend deletion |
| Old snapshots | > 90 days, no AMI | Recommend deletion |
| Dev env off-hours | Weekdays 20:00–08:00 UTC, weekends | Auto-scale to zero |
