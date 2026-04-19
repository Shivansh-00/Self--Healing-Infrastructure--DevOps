# =============================================================================
# Staging Environment — Terraform Variables
# =============================================================================
# Near-production topology with moderate capacity. Multi-AZ where supported.
# =============================================================================

# General
project_name = "self-healing-infra"
environment  = "staging"
aws_region   = "us-east-1"

# Networking
vpc_cidr           = "10.1.0.0/16"
availability_zones = ["us-east-1a", "us-east-1b", "us-east-1c"]
single_nat_gateway = true

# EKS
eks_cluster_version = "1.29"

eks_system_instance_types     = ["m6i.xlarge"]
eks_monitoring_instance_types = ["r6i.xlarge"]
eks_ml_instance_types         = ["g5.xlarge"]
eks_app_instance_types        = ["m6i.large"]

eks_app_desired_size = 3
eks_app_min_size     = 2
eks_app_max_size     = 10

# RDS
rds_instance_class        = "db.r6g.large"
rds_allocated_storage     = 100
rds_max_allocated_storage = 300
rds_multi_az              = true

# ElastiCache
redis_node_type          = "cache.r6g.large"
redis_num_cache_clusters = 2

# MSK
msk_broker_instance_type = "kafka.m5.large"
msk_ebs_volume_size      = 100

# S3
s3_force_destroy = false

# Monitoring
alarm_email = ""
