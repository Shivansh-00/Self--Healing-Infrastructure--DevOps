# =============================================================================
# IAM Module — Variables
# =============================================================================

variable "name_prefix" {
  description = "Resource name prefix"
  type        = string
}

variable "eks_oidc_provider_arn" {
  description = "ARN of the EKS OIDC identity provider"
  type        = string
}

variable "eks_oidc_provider_url" {
  description = "URL of the EKS OIDC identity provider (without https://)"
  type        = string
}

variable "s3_model_bucket_arn" {
  description = "ARN of the S3 bucket for ML models"
  type        = string
}

variable "s3_logs_bucket_arn" {
  description = "ARN of the S3 bucket for healing action logs"
  type        = string
}

variable "rds_resource_id" {
  description = "RDS instance resource ID for IAM auth"
  type        = string
}

variable "msk_cluster_arn" {
  description = "ARN of the MSK (Kafka) cluster"
  type        = string
}

variable "environment" {
  description = "Environment name"
  type        = string
}
