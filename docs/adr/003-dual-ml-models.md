# ADR-003: Dual ML Model Strategy (Isolation Forest + LSTM)

**Date:** 2026-04-18  
**Status:** Accepted  
**Deciders:** Platform Engineering + ML Engineering  

## Context

The anomaly detection system needs to:
1. Detect anomalies in real-time (< 1 second)
2. Predict failures 5–30 minutes before they occur
3. Handle cold-start scenarios (new services, no historical data)
4. Minimize false positives (< 5% target)

Single-model approaches have limitations:
- Statistical methods (Z-score, moving average) produce too many false positives
- Deep learning models (LSTM, Transformer) are slow for real-time and need warm-up data
- Tree-based models (Isolation Forest) miss temporal patterns

## Decision

**Use a dual-model ensemble: Isolation Forest for real-time detection + LSTM Autoencoder for predictive detection.**

## Rationale

### Isolation Forest (Real-Time Path)
- **Unsupervised:** Works without labeled anomaly data (critical for cold start)
- **Fast:** <5ms inference on CPU. Handles millions of evaluations/second
- **Point anomaly detection:** Excellent at detecting single data points that deviate from normal distribution
- **Low resource cost:** Runs on CPU, model size ~2MB

### LSTM Autoencoder (Predictive Path)
- **Temporal patterns:** Captures time-series sequences (memory leak growth, gradual degradation)
- **Prediction:** Reconstruction error increases *before* failure, giving early warning
- **Contextual anomalies:** Detects patterns that are anomalous in context but not in isolation

### Ensemble Logic
```
IF isolation_forest.score > threshold AND lstm.reconstruction_error > threshold:
    severity = CRITICAL, confidence = max(if_score, lstm_score)
ELIF isolation_forest.score > threshold:
    severity = WARNING, confidence = if_score
ELIF lstm.reconstruction_error > threshold:
    severity = WARNING, confidence = lstm_score, type = PREDICTION
ELSE:
    no anomaly
```

## Trade-offs

- **Complexity:** Two models to maintain, version, and monitor. Mitigated by clear separation of concerns and independent deployment.
- **GPU cost:** LSTM benefits from GPU (~$486/mo per g5.xlarge). Mitigated by using Spot instances.
- **Tuning:** Two sets of hyperparameters and thresholds. Mitigated by automated threshold tuning via feedback loop.

## Consequences

- Anomaly Detector service runs both models in parallel (async)
- Model artifacts stored in S3 with versioning
- Separate retraining schedules (IF: weekly, LSTM: daily)
- Dashboard shows per-model confidence scores
- Feedback loop tracks which model caught true positives
