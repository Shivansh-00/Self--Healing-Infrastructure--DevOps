# Self-Healing Cloud Infrastructure — System Design Document

**Version:** 1.0.0  
**Status:** Living Document  
**Authors:** Platform Engineering Team  
**Last Updated:** 2026-04-18  

---

## 1. Executive Summary

This document describes the architecture of a production-grade AI-driven self-healing cloud infrastructure system. The system continuously monitors infrastructure health through metrics, logs, and traces; detects anomalies using machine learning models; predicts failures before they occur; and automatically executes corrective actions — all without human intervention.

**Design principles:**
- **Observe Everything:** No blind spots. Every component emits metrics, logs, and traces.
- **Predict, Don't React:** ML models forecast failures 5–30 minutes ahead.
- **Automate Ruthlessly:** Every known failure mode has an automated remediation.
- **Fail Safely:** Every automated action has blast radius limits and rollback capability.
- **Improve Continuously:** Feedback loops retrain models and refine policies.

---

## 2. System Context

```
┌─────────────────────────────────────────────────────────────────┐
│                        EXTERNAL USERS                           │
│              (Engineers, SREs, Stakeholders)                     │
└──────────────────────────┬──────────────────────────────────────┘
                           │ HTTPS / gRPC
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    API GATEWAY (FastAPI)                         │
│         Authentication · Rate Limiting · Routing                │
└──────────────────────────┬──────────────────────────────────────┘
                           │
              ┌────────────┼────────────┐
              ▼            ▼            ▼
     ┌──────────────┐ ┌──────────┐ ┌───────────────┐
     │   Metrics    │ │ Anomaly  │ │   Healing     │
     │  Collector   │ │ Detector │ │  Controller   │
     └──────┬───────┘ └────┬─────┘ └───────┬───────┘
            │              │               │
            ▼              ▼               ▼
     ┌──────────────┐ ┌──────────┐ ┌───────────────┐
     │  Prometheus  │ │  Kafka   │ │  Kubernetes   │
     │  + Grafana   │ │ Streams  │ │     API       │
     └──────────────┘ └──────────┘ └───────────────┘
```

---

## 3. Architecture Overview

### 3.1 High-Level Architecture

The system follows an **event-driven microservices architecture** deployed on Kubernetes (EKS). It consists of six primary subsystems:

| Subsystem | Responsibility | Core Technology |
|-----------|---------------|-----------------|
| **Data Plane** | Collect metrics, logs, traces from all infrastructure | Prometheus, OpenTelemetry, Fluent Bit |
| **Analytics Plane** | Process telemetry streams, detect anomalies | Kafka, Python ML services |
| **Decision Plane** | Evaluate policies, decide remediation actions | Custom Kubernetes Operator (Python) |
| **Action Plane** | Execute healing actions against infrastructure | K8s API, AWS SDK, Terraform |
| **Control Plane** | API, dashboard, configuration management | FastAPI, Grafana |
| **Feedback Plane** | Track action outcomes, retrain models | PostgreSQL, ML training pipeline |

### 3.2 Deployment Topology

```
AWS Region: us-east-1
├── VPC (10.0.0.0/16)
│   ├── Public Subnets (3 AZs)
│   │   ├── NAT Gateways
│   │   ├── ALB (Application Load Balancer)
│   │   └── Bastion Host (emergency access)
│   │
│   ├── Private Subnets (3 AZs)
│   │   ├── EKS Worker Nodes (managed node groups)
│   │   │   ├── System Node Group (m6i.xlarge × 3) — core platform
│   │   │   ├── Monitoring Node Group (r6i.xlarge × 3) — Prometheus, ELK
│   │   │   ├── ML Node Group (g5.xlarge × 2) — anomaly detection
│   │   │   └── App Node Group (m6i.large × 3–20, autoscaling)
│   │   │
│   │   ├── RDS PostgreSQL (Multi-AZ, db.r6g.large)
│   │   ├── ElastiCache Redis (cluster mode, cache.r6g.large)
│   │   └── MSK (Kafka) — 3 brokers
│   │
│   └── Isolated Subnets (3 AZs)
│       └── S3 VPC Endpoint, Secrets Manager
│
├── ECR (Container Registry)
├── S3 (ML model artifacts, Terraform state, logs archive)
├── CloudWatch (AWS-level metrics, billing alerts)
└── IAM (IRSA — IAM Roles for Service Accounts)
```

### 3.3 Why This Topology

| Decision | Rationale |
|----------|-----------|
| **3 AZs** | Survives complete AZ failure. AWS SLA requires multi-AZ for 99.99%. |
| **Private subnets for workloads** | Zero direct internet exposure. All egress through NAT. |
| **Separate node groups** | Resource isolation. ML workloads don't starve monitoring. Separate scaling policies. |
| **Managed Kafka (MSK)** | Operational overhead of self-managed Kafka is extreme. MSK handles replication, patching, scaling. |
| **Multi-AZ RDS** | Automatic failover in <60s. RPO=0 with synchronous replication. |
| **IRSA over static credentials** | Pod-level IAM. No long-lived credentials. Automatic rotation. |

---

## 4. Component Deep Dive

### 4.1 Metrics Collector Service

**Purpose:** Aggregates metrics from Prometheus, CloudWatch, and custom application metrics into a unified stream.

**Architecture:**
- Runs as a Kubernetes Deployment (3 replicas)
- Scrapes Prometheus `/metrics` endpoints via service discovery
- Pulls CloudWatch metrics via AWS SDK
- Publishes normalized metrics to Kafka topic `metrics.raw`
- Exposes its own `/metrics` endpoint (self-monitoring)

**Technology:** Python (FastAPI), `prometheus_client`, `boto3`, `confluent-kafka`

**Scaling:** Horizontal — each replica handles a partition of targets via consistent hashing.

**Failure Mode:**
- If Kafka is down → buffers in-memory (bounded ring buffer, 10K events) + writes to local disk fallback
- If Prometheus is down → CloudWatch metrics still flow (degraded mode)

### 4.2 Anomaly Detector Service

**Purpose:** Consumes metrics streams, runs ML models, detects anomalies, and publishes alerts.

**Architecture:**
- Runs as a Kubernetes Deployment (2–5 replicas, HPA based on Kafka consumer lag)
- Consumes from Kafka topic `metrics.raw`
- Runs two model types in parallel:
  1. **Isolation Forest** — Real-time point anomaly detection (low latency, <50ms)
  2. **LSTM Autoencoder** — Time-series pattern detection (batch windows, 5-min intervals)
- Publishes anomalies to Kafka topic `anomalies.detected`
- Stores predictions in PostgreSQL for feedback loop

**Model Serving:**
- Models loaded from S3 at startup
- Hot-reload via S3 event notification (no restart needed)
- Model versioning via MLflow artifact tracking
- A/B testing: canary model gets 10% traffic, champion gets 90%

**Why Two Models:**

| Model | Strength | Weakness |
|-------|----------|----------|
| Isolation Forest | Fast, good at point anomalies, low resource usage | Misses temporal patterns |
| LSTM Autoencoder | Captures time-series patterns, predicts future | Higher latency, needs GPU |

Running both gives **defense in depth** — if one misses an anomaly, the other catches it.

### 4.3 Healing Controller

**Purpose:** The brain of the system. Evaluates anomalies against policies and executes remediation actions.

**Architecture:**
- Runs as a **Kubernetes Operator** (single leader, with leader election)
- Watches Custom Resource `HealingPolicy` CRD
- Consumes from Kafka topic `anomalies.detected`
- Evaluates anomalies against policy rules (priority-ordered)
- Executes actions via action plugins:
  - `RestartPodAction` — kills and restarts unhealthy pods
  - `ScaleAction` — adjusts HPA min/max replicas
  - `RollbackAction` — reverts to previous Deployment revision
  - `DrainNodeAction` — cordons and drains a failing node
  - `NotifyAction` — sends alerts to Slack/PagerDuty
- Records all actions in PostgreSQL audit log
- Publishes action results to Kafka topic `actions.results`

**Safety Mechanisms:**

| Mechanism | Description |
|-----------|-------------|
| **Blast Radius Limit** | Max 1 pod restart per service per 5 minutes |
| **Circuit Breaker** | If 3 consecutive actions fail, stop and page human |
| **Dry Run Mode** | New policies run in dry-run for 24h before activation |
| **Rollback Window** | Every action records undo steps. Auto-rollback if health doesn't improve in 5 min. |
| **Human Override** | Emergency kill switch via API + Slack command |

### 4.4 API Gateway

**Purpose:** Single entry point for all external interactions.

**Routes:**
- `GET /api/v1/health` — System health
- `GET /api/v1/metrics` — Current metrics summary
- `GET /api/v1/anomalies` — Detected anomalies (paginated)
- `GET /api/v1/actions` — Healing action audit log
- `POST /api/v1/policies` — Create/update healing policies
- `POST /api/v1/actions/execute` — Manual action trigger
- `GET /api/v1/models/status` — ML model status
- `POST /api/v1/models/retrain` — Trigger model retraining

**Security:**
- JWT authentication (issued by Vault)
- RBAC: `viewer`, `operator`, `admin` roles
- Rate limiting: 100 req/s per user, 1000 req/s global
- Request validation via Pydantic models

### 4.5 Notification Service

**Purpose:** Fan-out alerts to multiple channels.

**Channels:** Slack, PagerDuty, Email (SES), Webhook

**Design:**
- Consumes from Kafka topic `notifications.outbound`
- At-least-once delivery with deduplication (Redis-based, 1-hour window)
- Severity-based routing:
  - `critical` → PagerDuty + Slack
  - `warning` → Slack only
  - `info` → Email digest (hourly)

### 4.6 Cost Optimizer Service

**Purpose:** Tracks cloud spend, identifies waste, and recommends or executes optimizations.

**Capabilities:**
- Pulls from AWS Cost Explorer API (daily)
- Identifies idle resources (CPU <5% for 7 days)
- Recommends right-sizing based on P95 usage
- Can auto-downscale non-production environments off-hours
- Reports via Grafana dashboard

---

## 5. Data Flow

### 5.1 Normal Operation (Happy Path)

```
Infrastructure → Prometheus scrape (15s interval)
    → Metrics Collector normalizes
    → Kafka topic: metrics.raw
    → Anomaly Detector consumes
    → No anomaly → metrics stored in Prometheus long-term
```

### 5.2 Anomaly Detected → Self-Healing

```
Anomaly Detector detects spike in error_rate (>5% threshold)
    → Publishes to Kafka topic: anomalies.detected
    → Healing Controller consumes
    → Matches policy: "high_error_rate_rollback"
    → Checks blast radius: OK (no recent actions on this service)
    → Executes RollbackAction: reverts deployment to revision N-1
    → Records action in PostgreSQL
    → Publishes to Kafka topic: actions.results
    → Notification Service sends Slack alert:
        "🔧 Auto-rolled back service-X from v2.3.1 to v2.3.0 
         due to error_rate=7.2% (threshold: 5%)"
    → Feedback loop: monitors error_rate for 5 min
    → If improved → action marked SUCCESS
    → If not → circuit breaker triggers, pages human
```

### 5.3 Predictive Healing

```
LSTM model detects memory growth pattern
    → Predicts OOM in ~15 minutes
    → Publishes prediction to anomalies.detected with type=PREDICTION
    → Healing Controller matches policy: "predicted_oom"
    → Executes ScaleAction: increases replica count by 2
    → Also executes NotifyAction: "Predicted OOM for service-Y in ~15m, scaled up"
    → After 20 min: checks if OOM occurred
    → If prevented → model gets positive feedback signal
    → If OOM still happened → model gets negative signal, parameters adjusted
```

---

## 6. Technology Decisions

### 6.1 Why EKS over ECS or raw EC2

| Factor | EKS | ECS | EC2 |
|--------|-----|-----|-----|
| Custom Operators | ✅ Native CRDs | ❌ No equivalent | ❌ Manual |
| Service Mesh | ✅ Istio/Linkerd | ⚠️ App Mesh only | ❌ Manual |
| Community ecosystem | ✅ Massive | ⚠️ AWS-only | ❌ None |
| Portability | ✅ Any K8s | ❌ AWS lock-in | ❌ AWS lock-in |
| Operational cost | ⚠️ Higher complexity | ✅ Simpler | ⚠️ Variable |

**Decision:** EKS. We need Custom Resource Definitions for HealingPolicy, and the Kubernetes ecosystem (Prometheus Operator, KEDA, Chaos Mesh) is essential.

### 6.2 Why Kafka over SQS/SNS

| Factor | Kafka (MSK) | SQS/SNS |
|--------|------------|---------|
| Replay capability | ✅ Consumer rewind | ❌ Message consumed once |
| Ordering guarantees | ✅ Per partition | ⚠️ FIFO queues only |
| Throughput | ✅ Millions/sec | ⚠️ Lower |
| Stream processing | ✅ Native | ❌ Need Kinesis |
| Multi-consumer | ✅ Consumer groups | ⚠️ Fan-out needed |

**Decision:** Kafka. We need replay (for retraining ML models on historical data), ordering (for time-series), and multiple consumers reading the same stream.

### 6.3 Why Isolation Forest + LSTM

| Factor | Isolation Forest | LSTM Autoencoder |
|--------|-----------------|------------------|
| Training data needed | Minimal (unsupervised) | Moderate (sequences) |
| Inference latency | <5ms | ~50–200ms |
| Temporal patterns | ❌ Point-in-time only | ✅ Captures sequences |
| Resource cost | Low (CPU) | High (GPU preferred) |
| Cold start | ✅ Works immediately | ⚠️ Needs warm-up |

**Decision:** Both. Isolation Forest handles real-time detection. LSTM handles prediction and pattern detection. Ensemble approach reduces false negatives.

---

## 7. Reliability Design

### 7.1 Failure Domains

| Component | Failure Impact | Mitigation |
|-----------|---------------|------------|
| Kafka broker down | Delayed anomaly detection | 3-broker cluster, replication factor 3 |
| Anomaly Detector OOM | No new detections | HPA scales on memory, PDB ensures min 2 |
| Healing Controller crash | No auto-remediation | Leader election, standby replica |
| PostgreSQL down | No audit log writes | Multi-AZ failover, write-ahead to Kafka |
| Prometheus down | No metrics collection | Thanos sidecar, cross-AZ replication |
| Complete AZ failure | Partial capacity loss | All components span 3 AZs |

### 7.2 SLOs (Service Level Objectives)

| SLO | Target | Measurement |
|-----|--------|-------------|
| Anomaly detection latency | P99 < 30s from metric emission | Kafka consumer lag + processing time |
| Healing action execution | P99 < 60s from anomaly detection | End-to-end trace |
| System availability | 99.95% (21.9 min downtime/month) | Synthetic monitoring |
| False positive rate | < 5% of detected anomalies | Manual review sample |
| Model prediction accuracy | > 80% for 15-min predictions | Backtesting on historical data |

### 7.3 Disaster Recovery

| Scenario | RTO | RPO | Strategy |
|----------|-----|-----|----------|
| Single pod failure | 30s | 0 | Kubernetes auto-restart |
| Node failure | 2 min | 0 | Pod rescheduling |
| AZ failure | 5 min | 0 | Multi-AZ deployment |
| Region failure | 30 min | 5 min | Cross-region S3 replication + Terraform re-apply |
| Data corruption | 1 hour | 1 hour | RDS point-in-time recovery |

---

## 8. Security Architecture

### 8.1 Network Security

```
Internet → ALB (TLS termination, WAF)
    → Ingress Controller (nginx, internal only)
    → Service Mesh (mTLS between all pods)
    → Network Policies (deny-all default, explicit allow)
```

### 8.2 Identity & Access

| Layer | Mechanism |
|-------|-----------|
| AWS IAM | IRSA (IAM Roles for Service Accounts) — no static keys |
| Kubernetes | RBAC, PodSecurityPolicies, OPA Gatekeeper |
| Application | JWT tokens issued by Vault, short-lived (1h) |
| Secrets | HashiCorp Vault with auto-unseal (AWS KMS) |
| Container | Non-root, read-only rootfs, no privilege escalation |

### 8.3 Supply Chain Security

- Container images scanned by Trivy in CI/CD
- Base images pinned to SHA256 digest (not tags)
- Signed images with Cosign/Sigstore
- Admission controller rejects unsigned images

---

## 9. Cost Model (Estimated Monthly)

| Component | Instance/Size | Count | Monthly Cost |
|-----------|--------------|-------|-------------|
| EKS Control Plane | — | 1 | $73 |
| System Nodes | m6i.xlarge | 3 | $432 |
| Monitoring Nodes | r6i.xlarge | 3 | $580 |
| ML Nodes | g5.xlarge | 2 | $972 |
| App Nodes (avg) | m6i.large | 5 | $360 |
| RDS PostgreSQL | db.r6g.large Multi-AZ | 1 | $380 |
| ElastiCache Redis | cache.r6g.large | 2 | $300 |
| MSK (Kafka) | kafka.m5.large | 3 | $540 |
| NAT Gateways | — | 3 | $100 |
| S3 + Data Transfer | — | — | $50 |
| **Total** | | | **~$3,787/mo** |

**Cost optimization levers:**
- Spot instances for ML node group (60% savings, with fallback to on-demand)
- Reserved instances for system/monitoring nodes (40% savings on 1-year commit)
- Scale app nodes to zero in dev environment off-hours
- S3 Intelligent-Tiering for log archives

---

## 10. Folder Structure

```
self-healing-infra/
├── .github/
│   └── workflows/           # CI/CD pipelines
│       ├── ci.yml
│       ├── cd-dev.yml
│       ├── cd-staging.yml
│       └── cd-prod.yml
│
├── docs/
│   ├── architecture/        # This document + diagrams
│   ├── adr/                 # Architecture Decision Records
│   └── runbooks/            # Operational runbooks
│
├── infrastructure/
│   ├── terraform/
│   │   ├── modules/         # Reusable Terraform modules
│   │   │   ├── vpc/
│   │   │   ├── eks/
│   │   │   ├── rds/
│   │   │   ├── elasticache/
│   │   │   ├── s3/
│   │   │   ├── iam/
│   │   │   └── monitoring/
│   │   └── environments/    # Environment-specific configs
│   │       ├── dev/
│   │       ├── staging/
│   │       └── prod/
│   └── helm-charts/         # Helm charts for our services
│       ├── anomaly-detector/
│       ├── healing-controller/
│       ├── api-gateway/
│       └── metrics-collector/
│
├── kubernetes/
│   ├── base/                # Kustomize base manifests
│   │   ├── namespaces/
│   │   ├── rbac/
│   │   └── network-policies/
│   └── overlays/            # Environment overlays
│       ├── dev/
│       ├── staging/
│       └── prod/
│
├── services/                # Microservice source code
│   ├── api-gateway/
│   ├── metrics-collector/
│   ├── anomaly-detector/
│   ├── healing-controller/
│   ├── notification-service/
│   └── cost-optimizer/
│
├── ml/                      # ML training & evaluation
│   ├── training/
│   ├── models/
│   └── evaluation/
│
├── deploy/
│   └── argocd/              # ArgoCD application manifests
│
├── scripts/                 # Operational scripts
│   ├── setup/
│   ├── chaos/
│   └── monitoring/
│
├── Makefile                 # Project-level commands
├── docker-compose.yml       # Local development
└── README.md
```

---

## 11. Next Steps

| Phase | Description | Dependency |
|-------|-------------|------------|
| Phase 2 | Infrastructure Setup (Terraform + AWS) | This document |
| Phase 3 | Kubernetes Cluster Setup | Phase 2 |
| Phase 4 | Application Deployment (Microservices) | Phase 3 |
| Phase 5 | CI/CD Pipeline Setup | Phase 4 |
| Phase 6 | Monitoring + Logging Setup | Phase 3 |
| Phase 7 | AI Anomaly Detection System | Phase 4 + Phase 6 |
| Phase 8 | Automation Engine (Self-healing) | Phase 7 |
| Phase 9 | Chaos Engineering Testing | Phase 8 |
| Phase 10 | Optimization & Scaling | All phases |
