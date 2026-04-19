# Runbook: Healing Controller Circuit Breaker Tripped

**Severity:** P1 — Self-healing disabled  
**Owner:** Platform Engineering Team  
**Last Updated:** 2026-04-18  

---

## Symptoms

- Alert: `HealingControllerCircuitBreakerOpen` fires
- Slack notification: "Circuit breaker tripped — 3 consecutive actions failed"
- `healing_controller_circuit_breaker_state` metric = 1 (open)
- No new healing actions being executed

---

## What This Means

The circuit breaker trips when **3 consecutive healing actions fail**. This is a safety mechanism — it prevents the controller from repeatedly executing failing actions that could worsen the situation.

**This is working as designed.** The system correctly detected that automated remediation is not working and stopped.

---

## Diagnosis Steps

### 1. Check What Failed

```bash
# Get recent failed actions
kubectl exec -n self-healing deploy/api-gateway -- \
  curl -s http://localhost:8000/api/v1/actions?status=failed&limit=10 | jq .

# Or query directly
psql -h localhost -U shi_admin -d self_healing -c "
  SELECT id, action_type, target_service, error_message, created_at
  FROM healing_actions
  WHERE status = 'failed'
  ORDER BY created_at DESC
  LIMIT 10;
"
```

### 2. Check the Controller Logs

```bash
kubectl logs -n self-healing deploy/healing-controller --tail=200 | \
  grep -E "ERROR|CIRCUIT|FAILED"
```

### 3. Check Kubernetes API Access

```bash
# Verify RBAC is intact
kubectl auth can-i --as=system:serviceaccount:self-healing:healing-controller \
  delete pods -n production

kubectl auth can-i --as=system:serviceaccount:self-healing:healing-controller \
  patch deployments -n production
```

---

## Resolution Actions

### Root Cause: Target Service Completely Down

If the target service is in a state where restart/rollback has no effect:
1. **Fix the root cause manually** (bad config, external dependency down, etc.)
2. Reset the circuit breaker:

```bash
kubectl exec -n self-healing deploy/healing-controller -- \
  curl -X POST http://localhost:8003/api/v1/circuit-breaker/reset
```

### Root Cause: RBAC Permission Revoked

```bash
# Re-apply RBAC
kubectl apply -f kubernetes/base/rbac/healing-controller-role.yaml
```

### Root Cause: Kubernetes API Server Overloaded

```bash
# Check API server health
kubectl get --raw /healthz
kubectl get --raw /readyz

# Check API server latency
kubectl get --raw /metrics | grep apiserver_request_duration
```

If API server is slow, the healing actions timeout. Wait for API server to recover, then reset circuit breaker.

### After Resolution: Reset Circuit Breaker

```bash
# Via API
curl -X POST https://api.example.com/api/v1/circuit-breaker/reset \
  -H "Authorization: Bearer $TOKEN"

# Via kubectl
kubectl exec -n self-healing deploy/healing-controller -- \
  curl -X POST http://localhost:8003/api/v1/circuit-breaker/reset
```

Verify it's working:
```promql
healing_controller_circuit_breaker_state == 0
healing_controller_actions_total{status="success"}
```

---

## Escalation

This is **P1** because self-healing is disabled. If not resolved in 10 minutes:
1. Page on-call SRE
2. Page service owner for the failing target service
3. Consider manual remediation while investigating
