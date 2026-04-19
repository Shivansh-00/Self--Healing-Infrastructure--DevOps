# 🛡️ Self-Healing Cloud Infrastructure

**Production-grade AI-driven self-healing cloud infrastructure system.**

Monitors infrastructure health, detects anomalies using ML, predicts failures before they happen, and automatically remediates — without human intervention.

---

## Architecture Overview

```
┌──────────────┐    ┌───────────────┐    ┌──────────────────┐    ┌───────────────┐
│   Metrics    │───▶│    Anomaly    │───▶│     Healing      │───▶│  Kubernetes   │
│  Collector   │    │   Detector    │    │   Controller     │    │   + AWS API   │
│              │    │ (IF + LSTM)   │    │  (K8s Operator)  │    │               │
└──────┬───────┘    └───────┬───────┘    └────────┬─────────┘    └───────────────┘
       │                    │                     │
       ▼                    ▼                     ▼
  Prometheus           Kafka (MSK)          PostgreSQL
  CloudWatch                               (Audit Log)
  OpenTelemetry
```

## Key Features

- **Real-time Anomaly Detection** — Isolation Forest (<5ms latency) for point anomalies
- **Predictive Failure Detection** — LSTM Autoencoder predicts failures 15–30 min ahead
- **Automated Remediation** — Pod restart, deployment rollback, autoscaling, node drain
- **Safety Mechanisms** — Blast radius limits, circuit breakers, dry-run mode, auto-rollback
- **Feedback Loop** — Actions tracked, outcomes measured, models retrained continuously
- **Chaos Engineering** — GameDay orchestration, Chaos Mesh integration, resilience scoring (A–F grades)
- **Optimization & Scaling** — Predictive autoscaler, resource right-sizing, capacity forecasting, load testing
- **Full Observability** — Prometheus + Grafana + ELK + OpenTelemetry

## Tech Stack

| Layer | Technologies |
|-------|-------------|
| Cloud | AWS (EKS, VPC, RDS, ElastiCache, MSK, S3, IAM) |
| IaC | Terraform |
| Orchestration | Kubernetes (EKS), Helm, Kustomize |
| CI/CD | GitHub Actions, ArgoCD |
| Monitoring | Prometheus, Grafana, OpenTelemetry |
| Logging | Fluent Bit, Elasticsearch, Kibana |
| ML | Python, Scikit-learn, TensorFlow, Isolation Forest, LSTM |
| Streaming | Apache Kafka (MSK) |
| Automation | Kubernetes Operator (kopf), KEDA |
| Security | HashiCorp Vault, RBAC, mTLS, OPA Gatekeeper |
| Chaos | Chaos Mesh |
| Backend | Python (FastAPI), REST APIs |
| Storage | PostgreSQL, Redis, S3 |

## Project Structure

```
self-healing-infra/
├── docs/                    # Architecture docs, ADRs, runbooks
├── infrastructure/
│   ├── terraform/           # IaC (modules + environments)
│   └── helm-charts/         # Helm charts for services
├── kubernetes/              # Kustomize manifests (base + overlays)
├── services/                # Microservice source code
│   ├── api-gateway/
│   ├── metrics-collector/
│   ├── anomaly-detector/
│   ├── healing-controller/
│   ├── notification-service/
│   ├── cost-optimizer/
│   └── chaos-engine/
├── ml/                      # ML training pipelines
├── deploy/argocd/           # ArgoCD application manifests
├── scripts/                 # Setup, chaos, performance, load testing
├── .github/workflows/       # CI/CD pipelines
├── docker-compose.yml       # Local development
└── Makefile                 # Project commands
```

## Quick Start

### Prerequisites

- AWS CLI v2 configured with appropriate credentials
- Terraform >= 1.7
- kubectl >= 1.29
- Helm >= 3.14
- Docker >= 24.0
- Python >= 3.12
- Make

### Local Development

```bash
# Clone the repository
git clone https://github.com/your-org/self-healing-infra.git
cd self-healing-infra

# Start local infrastructure (Kafka, PostgreSQL, Redis, Prometheus)
make dev-up

# Run all services locally
make dev-services

# Run tests
make test

# View local Grafana dashboard
open http://localhost:3000
```

### Deploy to AWS

```bash
# Phase 1: Infrastructure
make infra-plan ENV=dev
make infra-apply ENV=dev

# Phase 2: Kubernetes Setup
make k8s-setup ENV=dev

# Phase 3: Deploy Services
make deploy ENV=dev

# Phase 4: Verify
make verify ENV=dev
```

## Development Phases

| Phase | Description | Status |
|-------|-------------|--------|
| 1 | System Design & Architecture | ✅ Complete |
| 2 | Infrastructure Setup (Terraform + AWS) | ✅ Complete |
| 3 | Kubernetes Cluster Setup | ✅ Complete |
| 4 | Application Deployment (Microservices) | ✅ Complete |
| 5 | CI/CD Pipeline Setup | ✅ Complete |
| 6 | Monitoring + Logging Setup | ✅ Complete |
| 7 | AI Anomaly Detection System | ✅ Complete |
| 8 | Automation Engine (Self-healing) | ✅ Complete |
| 9 | Chaos Engineering Testing | ✅ Complete |
| 10 | Optimization & Scaling | ✅ Complete |

## Documentation

- [System Design Document](docs/architecture/SYSTEM_DESIGN.md)
- [Architecture Diagrams](docs/architecture/ARCHITECTURE_DIAGRAMS.md)
- [Component Specifications](docs/architecture/COMPONENT_SPECS.md)
- Architecture Decision Records:
  - [ADR-001: Use EKS](docs/adr/001-use-eks.md)
  - [ADR-002: Use Kafka](docs/adr/002-use-kafka.md)
  - [ADR-003: Dual ML Models](docs/adr/003-dual-ml-models.md)
  - [ADR-004: Healing Operator](docs/adr/004-healing-operator.md)
  - [ADR-005: GitOps with ArgoCD](docs/adr/005-gitops-argocd.md)

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/my-feature`)
3. Commit changes (`git commit -m 'Add feature'`)
4. Push to branch (`git push origin feature/my-feature`)
5. Open a Pull Request

All PRs require:
- Passing CI checks (lint, test, security scan)
- Architecture review for infrastructure changes
- At least 1 approval from platform team

## License

MIT License. See [LICENSE](LICENSE) for details.
