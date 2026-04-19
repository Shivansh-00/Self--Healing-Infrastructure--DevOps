# Architecture Diagrams

All diagrams below are in Mermaid format, rendered by GitHub and most Markdown viewers.

---

## 1. High-Level System Architecture

```mermaid
graph TB
    subgraph "External"
        Users["👤 SREs / Engineers"]
        Slack["💬 Slack"]
        PD["📟 PagerDuty"]
    end

    subgraph "Edge Layer"
        ALB["AWS ALB<br/>TLS + WAF"]
        Ingress["NGINX Ingress<br/>Controller"]
    end

    subgraph "Control Plane Services"
        API["API Gateway<br/>(FastAPI)"]
        Dash["Grafana<br/>Dashboard"]
    end

    subgraph "Data Plane"
        Prom["Prometheus"]
        OTel["OpenTelemetry<br/>Collector"]
        FluentBit["Fluent Bit"]
        CW["AWS CloudWatch"]
    end

    subgraph "Message Bus"
        Kafka["Apache Kafka (MSK)<br/>Topics: metrics.raw, anomalies.detected,<br/>actions.results, notifications.outbound"]
    end

    subgraph "Analytics Plane"
        MC["Metrics Collector<br/>(Python)"]
        AD["Anomaly Detector<br/>(IF + LSTM)"]
    end

    subgraph "Decision & Action Plane"
        HC["Healing Controller<br/>(K8s Operator)"]
        Actions["Action Plugins<br/>Restart | Scale | Rollback | Drain"]
    end

    subgraph "Supporting Services"
        NS["Notification<br/>Service"]
        CO["Cost<br/>Optimizer"]
    end

    subgraph "Data Stores"
        PG["PostgreSQL<br/>(Audit + Feedback)"]
        Redis["Redis<br/>(Cache + Dedup)"]
        S3["S3<br/>(Models + Logs)"]
        ES["Elasticsearch<br/>(Log Search)"]
    end

    subgraph "Infrastructure Targets"
        K8s["Kubernetes API"]
        AWS_API["AWS APIs"]
        TF["Terraform<br/>State"]
    end

    Users --> ALB --> Ingress --> API
    Users --> Dash
    
    Prom --> MC
    CW --> MC
    OTel --> MC
    FluentBit --> ES
    
    MC --> Kafka
    Kafka --> AD
    AD --> Kafka
    Kafka --> HC
    HC --> Actions
    Actions --> K8s
    Actions --> AWS_API
    
    Kafka --> NS
    NS --> Slack
    NS --> PD
    
    HC --> PG
    AD --> PG
    AD --> S3
    AD --> Redis
    NS --> Redis
    CO --> AWS_API

    style Kafka fill:#e74c3c,color:#fff
    style AD fill:#9b59b6,color:#fff
    style HC fill:#2ecc71,color:#fff
    style API fill:#3498db,color:#fff
    style Prom fill:#e67e22,color:#fff
```

---

## 2. Data Flow — Anomaly Detection Pipeline

```mermaid
sequenceDiagram
    participant Infra as Infrastructure
    participant Prom as Prometheus
    participant MC as Metrics Collector
    participant Kafka as Kafka
    participant IF as Isolation Forest
    participant LSTM as LSTM Model
    participant HC as Healing Controller
    participant K8s as Kubernetes API
    participant NS as Notification Svc
    participant DB as PostgreSQL

    Infra->>Prom: expose /metrics (15s scrape)
    Prom->>MC: pull metrics via PromQL
    MC->>Kafka: publish to metrics.raw
    
    par Real-time Detection
        Kafka->>IF: consume metric event
        IF->>IF: score isolation (< 50ms)
        IF->>Kafka: publish anomaly (if score > threshold)
    and Time-Series Prediction
        Kafka->>LSTM: consume metric window (5 min)
        LSTM->>LSTM: encode → decode → measure reconstruction error
        LSTM->>Kafka: publish prediction (if error > threshold)
    end

    Kafka->>HC: consume anomaly event
    HC->>HC: match against HealingPolicy CRDs
    HC->>HC: check blast radius limits
    HC->>K8s: execute action (e.g., rollback)
    HC->>DB: record action in audit log
    HC->>Kafka: publish to actions.results
    Kafka->>NS: consume action result
    NS->>NS: route by severity
```

---

## 3. Self-Healing Feedback Loop

```mermaid
graph LR
    A["📊 Collect Metrics"] --> B["🔍 Detect Anomaly"]
    B --> C["📋 Evaluate Policy"]
    C --> D["⚡ Execute Action"]
    D --> E["📈 Monitor Outcome"]
    E -->|"Success"| F["✅ Record Positive<br/>Feedback"]
    E -->|"Failure"| G["❌ Rollback Action<br/>+ Record Negative"]
    F --> H["🧠 Retrain Model"]
    G --> H
    H --> A

    style A fill:#3498db,color:#fff
    style B fill:#9b59b6,color:#fff
    style C fill:#e67e22,color:#fff
    style D fill:#2ecc71,color:#fff
    style E fill:#1abc9c,color:#fff
    style F fill:#27ae60,color:#fff
    style G fill:#e74c3c,color:#fff
    style H fill:#8e44ad,color:#fff
```

---

## 4. Infrastructure Deployment Topology

```mermaid
graph TB
    subgraph "AWS Region: us-east-1"
        subgraph "VPC 10.0.0.0/16"
            subgraph "Public Subnets"
                AZ1_PUB["AZ-1a<br/>10.0.1.0/24"]
                AZ2_PUB["AZ-1b<br/>10.0.2.0/24"]
                AZ3_PUB["AZ-1c<br/>10.0.3.0/24"]
                NAT1["NAT GW"]
                NAT2["NAT GW"]
                NAT3["NAT GW"]
                ALB2["ALB"]
            end
            
            subgraph "Private Subnets"
                AZ1_PRIV["AZ-1a<br/>10.0.10.0/24"]
                AZ2_PRIV["AZ-1b<br/>10.0.11.0/24"]
                AZ3_PRIV["AZ-1c<br/>10.0.12.0/24"]
                
                subgraph "EKS Cluster"
                    SYS["System Nodes<br/>m6i.xlarge × 3"]
                    MON["Monitoring Nodes<br/>r6i.xlarge × 3"]
                    ML["ML Nodes<br/>g5.xlarge × 2"]
                    APP["App Nodes<br/>m6i.large × 3-20"]
                end
                
                RDS["RDS PostgreSQL<br/>Multi-AZ"]
                REDIS2["ElastiCache<br/>Redis Cluster"]
                MSK["MSK Kafka<br/>3 Brokers"]
            end
            
            subgraph "Isolated Subnets"
                S3_EP["S3 VPC Endpoint"]
                SM["Secrets Manager"]
            end
        end
        
        ECR["ECR Registry"]
        S3_2["S3 Buckets"]
    end

    ALB2 --> SYS
    NAT1 --> AZ1_PRIV
    NAT2 --> AZ2_PRIV
    NAT3 --> AZ3_PRIV
```

---

## 5. CI/CD Pipeline Flow

```mermaid
graph LR
    subgraph "Developer"
        PR["Pull Request"]
    end
    
    subgraph "GitHub Actions"
        LINT["Lint + Format"]
        TEST["Unit Tests"]
        SCAN["Security Scan<br/>(Trivy + Snyk)"]
        BUILD["Docker Build"]
        PUSH["Push to ECR"]
        SIGN["Sign Image<br/>(Cosign)"]
    end
    
    subgraph "ArgoCD"
        SYNC["Sync Detection"]
        DIFF["Diff Preview"]
        DEV_DEPLOY["Deploy Dev"]
        SMOKE["Smoke Tests"]
        STG_DEPLOY["Deploy Staging"]
        INT_TEST["Integration Tests"]
        CANARY["Canary Deploy<br/>(10% → 50% → 100%)"]
        PROD_DEPLOY["Deploy Prod"]
    end
    
    subgraph "Monitoring"
        HEALTH["Health Checks"]
        METRICS2["Metrics Validation"]
        AUTO_RB["Auto Rollback<br/>(if errors > threshold)"]
    end

    PR --> LINT --> TEST --> SCAN --> BUILD --> PUSH --> SIGN
    SIGN --> SYNC --> DIFF --> DEV_DEPLOY --> SMOKE
    SMOKE --> STG_DEPLOY --> INT_TEST
    INT_TEST --> CANARY --> PROD_DEPLOY
    PROD_DEPLOY --> HEALTH --> METRICS2
    METRICS2 -->|"Unhealthy"| AUTO_RB

    style SCAN fill:#e74c3c,color:#fff
    style CANARY fill:#f39c12,color:#fff
    style AUTO_RB fill:#e74c3c,color:#fff
```

---

## 6. Kafka Topic Architecture

```mermaid
graph LR
    subgraph "Producers"
        MC2["Metrics Collector"]
        AD2["Anomaly Detector"]
        HC2["Healing Controller"]
    end

    subgraph "Kafka Topics"
        T1["metrics.raw<br/>partitions: 12<br/>retention: 7d"]
        T2["anomalies.detected<br/>partitions: 6<br/>retention: 30d"]
        T3["actions.results<br/>partitions: 3<br/>retention: 90d"]
        T4["notifications.outbound<br/>partitions: 3<br/>retention: 7d"]
        T5["metrics.dead-letter<br/>partitions: 1<br/>retention: 30d"]
    end

    subgraph "Consumers"
        AD3["Anomaly Detector"]
        HC3["Healing Controller"]
        NS2["Notification Service"]
        FB["Feedback Processor"]
        ARCHIVE["S3 Archiver"]
    end

    MC2 --> T1
    AD2 --> T2
    HC2 --> T3
    HC2 --> T4
    
    T1 --> AD3
    T2 --> HC3
    T3 --> NS2
    T3 --> FB
    T4 --> NS2
    T1 --> ARCHIVE
    T5 --> ARCHIVE

    style T1 fill:#e74c3c,color:#fff
    style T2 fill:#9b59b6,color:#fff
    style T3 fill:#2ecc71,color:#fff
    style T4 fill:#3498db,color:#fff
    style T5 fill:#95a5a6,color:#fff
```

---

## 7. Healing Policy Decision Tree

```mermaid
graph TD
    START["Anomaly Event<br/>Received"] --> TYPE{Anomaly Type?}
    
    TYPE -->|"HIGH_ERROR_RATE"| ERR_CHECK{"Error Rate<br/>> 10%?"}
    ERR_CHECK -->|"Yes"| ROLLBACK["🔄 Rollback<br/>to N-1"]
    ERR_CHECK -->|"No (5-10%)"| RESTART["🔃 Restart<br/>Unhealthy Pods"]
    
    TYPE -->|"HIGH_LATENCY"| LAT_CHECK{"P99 > 5s?"}
    LAT_CHECK -->|"Yes"| SCALE_UP["📈 Scale Up<br/>+50% replicas"]
    LAT_CHECK -->|"No (2-5s)"| NOTIFY_WARN["⚠️ Warn<br/>Slack Alert"]
    
    TYPE -->|"MEMORY_PRESSURE"| MEM_CHECK{"Predicted<br/>OOM?"}
    MEM_CHECK -->|"Yes"| SCALE_MEM["📈 Scale + Alert"]
    MEM_CHECK -->|"No"| MONITOR["👁 Monitor<br/>(no action)"]
    
    TYPE -->|"NODE_UNHEALTHY"| DRAIN["🚿 Drain Node<br/>+ Replace"]
    
    ROLLBACK --> BLAST{"Blast Radius<br/>OK?"}
    RESTART --> BLAST
    SCALE_UP --> BLAST
    DRAIN --> BLAST
    SCALE_MEM --> BLAST
    
    BLAST -->|"Yes"| EXECUTE["✅ Execute Action"]
    BLAST -->|"No (limit hit)"| DEFER["⏸ Defer + Page Human"]
    
    EXECUTE --> OUTCOME{"Health<br/>Improved?"}
    OUTCOME -->|"Yes"| SUCCESS["✅ Mark Success"]
    OUTCOME -->|"No"| AUTO_ROLLBACK["↩️ Undo Action<br/>+ Circuit Break"]

    style ROLLBACK fill:#e74c3c,color:#fff
    style SCALE_UP fill:#2ecc71,color:#fff
    style DRAIN fill:#e67e22,color:#fff
    style EXECUTE fill:#27ae60,color:#fff
    style AUTO_ROLLBACK fill:#c0392b,color:#fff
```
