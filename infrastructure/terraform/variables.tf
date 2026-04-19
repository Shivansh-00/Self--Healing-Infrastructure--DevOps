# =============================================================================
# General
# =============================================================================
variable "project_name" {
  description = "Project identifier used for resource naming and tagging"
  type        = string
  default     = "self-healing-infra"

  validation {
    condition     = can(regex("^[a-z0-9-]+$", var.project_name))
    error_message = "project_name must contain only lowercase letters, numbers, and hyphens."
  }
}

variable "environment" {
  description = "Deployment environment (dev, staging, production)"
  type        = string

  validation {
    condition     = contains(["dev", "staging", "production"], var.environment)
    error_message = "environment must be one of: dev, staging, production."
  }
}

variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

# =============================================================================
# Networking
# =============================================================================
variable "vpc_cidr" {
  description = "CIDR block for the VPC"
  type        = string
  default     = "10.0.0.0/16"

  validation {
    condition     = can(cidrhost(var.vpc_cidr, 0))
    error_message = "vpc_cidr must be a valid CIDR block."
  }
}

variable "availability_zones" {
  description = "List of availability zones to use"
  type        = list(string)
  default     = ["us-east-1a", "us-east-1b", "us-east-1c"]
}

variable "single_nat_gateway" {
  description = "Use a single NAT gateway (cost savings for non-prod)"
  type        = bool
  default     = false
}

# =============================================================================
# EKS
# =============================================================================
variable "eks_cluster_version" {
  description = "Kubernetes version for EKS"
  type        = string
  default     = "1.29"
}

variable "eks_system_instance_types" {
  description = "Instance types for system node group"
  type        = list(string)
  default     = ["m6i.xlarge"]
}

variable "eks_monitoring_instance_types" {
  description = "Instance types for monitoring node group"
  type        = list(string)
  default     = ["r6i.xlarge"]
}

variable "eks_ml_instance_types" {
  description = "Instance types for ML node group"
  type        = list(string)
  default     = ["g5.xlarge"]
}

variable "eks_app_instance_types" {
  description = "Instance types for application node group"
  type        = list(string)
  default     = ["m6i.large"]
}

variable "eks_app_min_size" {
  description = "Minimum number of app nodes"
  type        = number
  default     = 3
}

variable "eks_app_max_size" {
  description = "Maximum number of app nodes"
  type        = number
  default     = 20
}

variable "eks_app_desired_size" {
  description = "Desired number of app nodes"
  type        = number
  default     = 3
}

# =============================================================================
# RDS (PostgreSQL)
# =============================================================================
variable "rds_instance_class" {
  description = "RDS instance class"
  type        = string
  default     = "db.r6g.large"
}

variable "rds_allocated_storage" {
  description = "Allocated storage in GB"
  type        = number
  default     = 100
}

variable "rds_max_allocated_storage" {
  description = "Max autoscaling storage in GB"
  type        = number
  default     = 500
}

variable "rds_multi_az" {
  description = "Enable Multi-AZ deployment"
  type        = bool
  default     = true
}

variable "rds_backup_retention_period" {
  description = "Days to retain automated backups"
  type        = number
  default     = 7
}

variable "rds_db_name" {
  description = "Name of the default database"
  type        = string
  default     = "selfhealingdb"
}

# =============================================================================
# ElastiCache (Redis)
# =============================================================================
variable "redis_node_type" {
  description = "ElastiCache node type"
  type        = string
  default     = "cache.r6g.large"
}

variable "redis_num_cache_clusters" {
  description = "Number of cache clusters (nodes) in the replication group"
  type        = number
  default     = 3
}

variable "redis_engine_version" {
  description = "Redis engine version"
  type        = string
  default     = "7.1"
}

# =============================================================================
# MSK (Kafka)
# =============================================================================
variable "msk_broker_instance_type" {
  description = "MSK broker instance type"
  type        = string
  default     = "kafka.m5.large"
}

variable "msk_number_of_broker_nodes" {
  description = "Number of Kafka broker nodes (must be multiple of AZ count)"
  type        = number
  default     = 3
}

variable "msk_kafka_version" {
  description = "Apache Kafka version"
  type        = string
  default     = "3.6.0"
}

variable "msk_ebs_volume_size" {
  description = "EBS volume size per broker in GB"
  type        = number
  default     = 100
}

# =============================================================================
# S3
# =============================================================================
variable "s3_force_destroy" {
  description = "Allow force destroy of S3 buckets (USE ONLY in dev)"
  type        = bool
  default     = false
}

# =============================================================================
# Monitoring
# =============================================================================
variable "enable_container_insights" {
  description = "Enable CloudWatch Container Insights on EKS"
  type        = bool
  default     = true
}

variable "alarm_email" {
  description = "Email for CloudWatch alarm notifications"
  type        = string
  default     = ""
}
