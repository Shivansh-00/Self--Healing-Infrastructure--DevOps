# =============================================================================
# Monitoring Module — Variables
# =============================================================================

variable "name_prefix" {
  description = "Resource name prefix"
  type        = string
}

variable "eks_cluster_name" {
  description = "EKS cluster name for CloudWatch dimensions"
  type        = string
}

variable "rds_identifier" {
  description = "RDS instance identifier"
  type        = string
}

variable "msk_cluster_name" {
  description = "MSK cluster name"
  type        = string
}

variable "redis_replication_group_id" {
  description = "ElastiCache Redis replication group ID"
  type        = string
}

variable "alarm_email" {
  description = "Email address for alarm notifications (empty string disables)"
  type        = string
  default     = ""
}

variable "environment" {
  description = "Environment name"
  type        = string
}
