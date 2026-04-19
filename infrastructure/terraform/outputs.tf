# =============================================================================
# Root Outputs — Exposed for downstream tooling, Helm values, and CI/CD
# =============================================================================

# -- Networking ---------------------------------------------------------------
output "vpc_id" {
  description = "VPC ID"
  value       = module.vpc.vpc_id
}

output "private_subnet_ids" {
  description = "Private subnet IDs (EKS worker nodes)"
  value       = module.vpc.private_subnet_ids
}

output "isolated_subnet_ids" {
  description = "Isolated subnet IDs (RDS, ElastiCache)"
  value       = module.vpc.isolated_subnet_ids
}

# -- EKS ---------------------------------------------------------------------
output "eks_cluster_name" {
  description = "EKS cluster name"
  value       = module.eks.cluster_name
}

output "eks_cluster_endpoint" {
  description = "EKS API server endpoint"
  value       = module.eks.cluster_endpoint
}

output "eks_cluster_ca_certificate" {
  description = "Base64-encoded cluster CA certificate"
  value       = module.eks.cluster_ca_certificate
  sensitive   = true
}

output "eks_oidc_provider_arn" {
  description = "OIDC provider ARN for IRSA"
  value       = module.eks.oidc_provider_arn
}

output "kubeconfig_command" {
  description = "AWS CLI command to update kubeconfig"
  value       = "aws eks update-kubeconfig --name ${module.eks.cluster_name} --region ${var.aws_region}"
}

# -- RDS ---------------------------------------------------------------------
output "rds_endpoint" {
  description = "RDS writer endpoint"
  value       = module.rds.db_endpoint
}

output "rds_port" {
  description = "RDS port"
  value       = module.rds.db_port
}

output "rds_secret_arn" {
  description = "Secrets Manager ARN for DB credentials"
  value       = module.rds.db_secret_arn
}

# -- ElastiCache --------------------------------------------------------------
output "redis_primary_endpoint" {
  description = "Redis primary endpoint"
  value       = module.elasticache.primary_endpoint
}

output "redis_port" {
  description = "Redis port"
  value       = module.elasticache.port
}

# -- MSK (Kafka) --------------------------------------------------------------
output "msk_bootstrap_brokers_tls" {
  description = "TLS bootstrap broker connection string"
  value       = module.msk.bootstrap_brokers_tls
}

output "msk_zookeeper_connect" {
  description = "ZooKeeper connection string"
  value       = module.msk.zookeeper_connect
}

# -- S3 -----------------------------------------------------------------------
output "s3_model_bucket" {
  description = "S3 bucket for ML model artifacts"
  value       = module.s3.model_bucket_name
}

output "s3_logs_bucket" {
  description = "S3 bucket for centralized logs"
  value       = module.s3.logs_bucket_name
}

# -- IAM (IRSA) ---------------------------------------------------------------
output "iam_metrics_collector_role_arn" {
  description = "IAM role ARN for metrics-collector service account"
  value       = module.iam.metrics_collector_role_arn
}

output "iam_anomaly_detector_role_arn" {
  description = "IAM role ARN for anomaly-detector service account"
  value       = module.iam.anomaly_detector_role_arn
}

output "iam_healing_controller_role_arn" {
  description = "IAM role ARN for healing-controller service account"
  value       = module.iam.healing_controller_role_arn
}

# -- Monitoring ----------------------------------------------------------------
output "cloudwatch_alarm_topic_arn" {
  description = "SNS topic ARN for CloudWatch alarms"
  value       = module.monitoring.alarm_topic_arn
}
