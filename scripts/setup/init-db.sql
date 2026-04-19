-- ==============================================================================
-- Self-Healing Infrastructure — PostgreSQL Schema Initialization
-- ==============================================================================
-- This script runs on first container startup to create the database schema.
-- ==============================================================================

-- Enable UUID extension
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ==============================================================================
-- Anomaly Events Table
-- Stores every anomaly detected by the ML models
-- ==============================================================================
CREATE TABLE IF NOT EXISTS anomaly_events (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    anomaly_type    VARCHAR(50) NOT NULL,
    severity        VARCHAR(20) NOT NULL CHECK (severity IN ('critical', 'warning', 'info')),
    source_metric   VARCHAR(200) NOT NULL,
    target_service  VARCHAR(100) NOT NULL,
    target_namespace VARCHAR(100) NOT NULL DEFAULT 'default',
    detection_model VARCHAR(100) NOT NULL,
    confidence      DECIMAL(5,4) NOT NULL CHECK (confidence >= 0 AND confidence <= 1),
    current_value   DOUBLE PRECISION NOT NULL,
    expected_min    DOUBLE PRECISION,
    expected_max    DOUBLE PRECISION,
    context         JSONB DEFAULT '{}',
    prediction      JSONB DEFAULT '{}',
    resolved_at     TIMESTAMPTZ,
    resolved_by     VARCHAR(100)
);

-- Partition by month for efficient retention
-- In production, use pg_partman for automated partition management
CREATE INDEX idx_anomaly_events_created_at ON anomaly_events (created_at DESC);
CREATE INDEX idx_anomaly_events_severity ON anomaly_events (severity);
CREATE INDEX idx_anomaly_events_service ON anomaly_events (target_service);
CREATE INDEX idx_anomaly_events_type ON anomaly_events (anomaly_type);
CREATE INDEX idx_anomaly_events_unresolved ON anomaly_events (created_at DESC) WHERE resolved_at IS NULL;

-- ==============================================================================
-- Healing Actions Table
-- Full audit log of every automated action taken
-- ==============================================================================
CREATE TABLE IF NOT EXISTS healing_actions (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    anomaly_id      UUID REFERENCES anomaly_events(id),
    policy_name     VARCHAR(200) NOT NULL,
    action_type     VARCHAR(50) NOT NULL,
    target_service  VARCHAR(100) NOT NULL,
    target_namespace VARCHAR(100) NOT NULL DEFAULT 'default',
    target_resource VARCHAR(200),
    params          JSONB DEFAULT '{}',
    status          VARCHAR(20) NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'executing', 'success', 'failed', 'rolled_back', 'skipped')),
    dry_run         BOOLEAN NOT NULL DEFAULT FALSE,
    started_at      TIMESTAMPTZ,
    completed_at    TIMESTAMPTZ,
    duration_ms     INTEGER,
    result          JSONB DEFAULT '{}',
    error_message   TEXT,
    rollback_action JSONB,
    triggered_by    VARCHAR(50) NOT NULL DEFAULT 'system'
                    CHECK (triggered_by IN ('system', 'manual', 'schedule'))
);

CREATE INDEX idx_healing_actions_created_at ON healing_actions (created_at DESC);
CREATE INDEX idx_healing_actions_status ON healing_actions (status);
CREATE INDEX idx_healing_actions_service ON healing_actions (target_service);
CREATE INDEX idx_healing_actions_anomaly ON healing_actions (anomaly_id);
CREATE INDEX idx_healing_actions_pending ON healing_actions (created_at) WHERE status = 'pending';

-- ==============================================================================
-- Healing Policies Table
-- Stores policy configurations (mirrors CRD in database for querying)
-- ==============================================================================
CREATE TABLE IF NOT EXISTS healing_policies (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    name            VARCHAR(200) UNIQUE NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    priority        INTEGER NOT NULL DEFAULT 100,
    dry_run         BOOLEAN NOT NULL DEFAULT TRUE,
    spec            JSONB NOT NULL,
    version         INTEGER NOT NULL DEFAULT 1,
    created_by      VARCHAR(100) NOT NULL DEFAULT 'system'
);

CREATE INDEX idx_healing_policies_enabled ON healing_policies (enabled, priority);

-- ==============================================================================
-- Model Performance Table
-- Tracks ML model accuracy for feedback loop
-- ==============================================================================
CREATE TABLE IF NOT EXISTS model_performance (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    model_name      VARCHAR(100) NOT NULL,
    model_version   VARCHAR(50) NOT NULL,
    anomaly_id      UUID REFERENCES anomaly_events(id),
    prediction_type VARCHAR(20) NOT NULL CHECK (prediction_type IN ('true_positive', 'false_positive', 'true_negative', 'false_negative')),
    confidence      DECIMAL(5,4),
    feedback_source VARCHAR(50) NOT NULL DEFAULT 'automated'
                    CHECK (feedback_source IN ('automated', 'manual', 'outcome'))
);

CREATE INDEX idx_model_performance_model ON model_performance (model_name, model_version);
CREATE INDEX idx_model_performance_recorded ON model_performance (recorded_at DESC);
CREATE INDEX idx_model_performance_type ON model_performance (prediction_type);

-- ==============================================================================
-- System Health Snapshots
-- Periodic snapshots of overall system health
-- ==============================================================================
CREATE TABLE IF NOT EXISTS system_health (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    overall_status  VARCHAR(20) NOT NULL CHECK (overall_status IN ('healthy', 'degraded', 'unhealthy')),
    components      JSONB NOT NULL DEFAULT '{}',
    active_anomalies INTEGER NOT NULL DEFAULT 0,
    pending_actions INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX idx_system_health_recorded ON system_health (recorded_at DESC);

-- ==============================================================================
-- Cost Optimization Records
-- ==============================================================================
CREATE TABLE IF NOT EXISTS cost_records (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    period_start    DATE NOT NULL,
    period_end      DATE NOT NULL,
    total_cost_usd  DECIMAL(12,2) NOT NULL,
    breakdown       JSONB NOT NULL DEFAULT '{}',
    recommendations JSONB DEFAULT '[]',
    savings_applied_usd DECIMAL(12,2) DEFAULT 0
);

CREATE INDEX idx_cost_records_period ON cost_records (period_start, period_end);

-- ==============================================================================
-- Trigger: Auto-update updated_at
-- ==============================================================================
CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER healing_policies_updated_at
    BEFORE UPDATE ON healing_policies
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

-- ==============================================================================
-- Insert default healing policies
-- ==============================================================================
INSERT INTO healing_policies (name, priority, dry_run, spec, created_by) VALUES
(
    'high-error-rate-rollback',
    100,
    TRUE,  -- Start in dry-run mode
    '{
        "description": "Rollback deployment if error rate exceeds 5%",
        "trigger": {
            "anomalyType": "HIGH_ERROR_RATE",
            "severity": ["critical"],
            "minConfidence": 0.8
        },
        "conditions": [{
            "metric": "error_rate",
            "operator": ">",
            "value": 0.05,
            "duration": "2m"
        }],
        "action": {
            "type": "rollback",
            "params": {"revisions": 1}
        },
        "safety": {
            "maxActionsPerHour": 3,
            "cooldownPeriod": "10m",
            "blastRadiusPercent": 25
        }
    }',
    'system'
),
(
    'high-latency-scale-up',
    200,
    TRUE,
    '{
        "description": "Scale up replicas if P99 latency exceeds 5s",
        "trigger": {
            "anomalyType": "HIGH_LATENCY",
            "severity": ["critical", "warning"],
            "minConfidence": 0.7
        },
        "conditions": [{
            "metric": "latency_p99",
            "operator": ">",
            "value": 5.0,
            "duration": "3m"
        }],
        "action": {
            "type": "scale_up",
            "params": {"scalePercent": 50, "maxReplicas": 20}
        },
        "safety": {
            "maxActionsPerHour": 5,
            "cooldownPeriod": "5m",
            "blastRadiusPercent": 100
        }
    }',
    'system'
),
(
    'predicted-oom-prevention',
    150,
    TRUE,
    '{
        "description": "Scale up before predicted OOM event",
        "trigger": {
            "anomalyType": "MEMORY_PRESSURE",
            "severity": ["critical", "warning"],
            "minConfidence": 0.75
        },
        "conditions": [{
            "metric": "memory_usage_percent",
            "operator": ">",
            "value": 0.85,
            "duration": "1m"
        }],
        "action": {
            "type": "scale_up",
            "params": {"scalePercent": 100, "maxReplicas": 10}
        },
        "safety": {
            "maxActionsPerHour": 3,
            "cooldownPeriod": "15m",
            "blastRadiusPercent": 100
        }
    }',
    'system'
);

-- ==============================================================================
-- Verify
-- ==============================================================================
DO $$
BEGIN
    RAISE NOTICE 'Database initialization complete.';
    RAISE NOTICE 'Tables: anomaly_events, healing_actions, healing_policies, model_performance, system_health, cost_records';
END $$;
