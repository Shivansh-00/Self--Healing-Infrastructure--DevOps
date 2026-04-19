# Runbook: Anomaly Detector Not Producing Events

**Severity:** P2 — Degraded anomaly detection  
**Owner:** Platform Engineering Team  
**Last Updated:** 2026-04-18  

---

## Symptoms

- No new entries in `anomalies.detected` Kafka topic
- Grafana dashboard "Anomaly Detection Rate" drops to 0
- Alert: `AnomalyDetectorConsumerLagHigh` fires

---

## Diagnosis Steps

### 1. Check Pod Health

```bash
kubectl get pods -n self-healing -l app=anomaly-detector
kubectl describe pod -n self-healing -l app=anomaly-detector
kubectl logs -n self-healing -l app=anomaly-detector --tail=100
```

**Expected:** All pods Running, no OOM kills, no CrashLoopBackoff.

### 2. Check Kafka Consumer Lag

```bash
# Get consumer group offset lag
kubectl exec -n self-healing deploy/anomaly-detector -- \
  python -c "
from confluent_kafka.admin import AdminClient
a = AdminClient({'bootstrap.servers': 'kafka:9092'})
# Check consumer group lag
"
```

Or via Prometheus:
```promql
kafka_consumer_group_lag{group="anomaly-detector", topic="metrics.raw"}
```

**Expected:** Lag < 1000. If lag growing → service is stuck or too slow.

### 3. Check Model Loading

```bash
kubectl logs -n self-healing -l app=anomaly-detector | grep -i "model"
```

**Expected:** `Model loaded: isolation_forest_v3`, `Model loaded: lstm_autoencoder_v2`

**If model load fails:**
```bash
# Check S3 model bucket
aws s3 ls s3://self-healing-infra-prod-models/latest/
```

### 4. Check Kafka Topic Health

```bash
kubectl exec -n self-healing deploy/anomaly-detector -- \
  kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic metrics.raw
```

**Expected:** All partitions have ISR = replication factor.

---

## Resolution Actions

### Consumer Stuck → Restart

```bash
kubectl rollout restart deployment/anomaly-detector -n self-healing
```

### Model Load Failure → Redeploy Model

```bash
aws s3 cp ml/models/isolation_forest_latest.joblib \
  s3://self-healing-infra-prod-models/latest/isolation_forest.joblib
aws s3 cp ml/models/lstm_autoencoder_latest.h5 \
  s3://self-healing-infra-prod-models/latest/lstm_autoencoder.h5

# Trigger model reload
kubectl exec -n self-healing deploy/anomaly-detector -- \
  curl -X POST http://localhost:8002/api/v1/models/reload
```

### OOM → Increase Memory Limits

```bash
kubectl patch deployment anomaly-detector -n self-healing --type json -p '[
  {"op": "replace", "path": "/spec/template/spec/containers/0/resources/limits/memory", "value": "8Gi"}
]'
```

### Kafka Partition Issue → Reassign

See Kafka operations runbook.

---

## Escalation

If unresolved after 15 minutes:
1. Page on-call SRE via PagerDuty
2. Consider enabling `dry-run` mode on Healing Controller to prevent stale detections from triggering actions
3. Engage ML team if model-related
