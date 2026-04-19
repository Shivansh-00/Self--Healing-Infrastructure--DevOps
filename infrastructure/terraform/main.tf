# =============================================================================
# Self-Healing Infrastructure — Root Module
# =============================================================================
# Orchestrates all child modules to provision the complete platform.
# =============================================================================

locals {
  name_prefix = "${var.project_name}-${var.environment}"

  # Subnet CIDR allocation (10.0.0.0/16 → 6 /20 blocks)
  public_subnets   = [for i, az in var.availability_zones : cidrsubnet(var.vpc_cidr, 4, i)]
  private_subnets  = [for i, az in var.availability_zones : cidrsubnet(var.vpc_cidr, 4, i + 3)]
  isolated_subnets = [for i, az in var.availability_zones : cidrsubnet(var.vpc_cidr, 4, i + 6)]
}

# -----------------------------------------------------------------------------
# 1. Networking (VPC)
# -----------------------------------------------------------------------------
module "vpc" {
  source = "./modules/vpc"

  name_prefix        = local.name_prefix
  vpc_cidr           = var.vpc_cidr
  availability_zones = var.availability_zones
  public_subnets     = local.public_subnets
  private_subnets    = local.private_subnets
  isolated_subnets   = local.isolated_subnets
  single_nat_gateway = var.single_nat_gateway
  environment        = var.environment
}

# -----------------------------------------------------------------------------
# 2. IAM (Roles, Policies, IRSA)
# -----------------------------------------------------------------------------
module "iam" {
  source = "./modules/iam"

  name_prefix            = local.name_prefix
  eks_oidc_provider_arn  = module.eks.oidc_provider_arn
  eks_oidc_provider_url  = module.eks.oidc_provider_url
  s3_model_bucket_arn    = module.s3.model_bucket_arn
  s3_logs_bucket_arn     = module.s3.logs_bucket_arn
  rds_resource_id        = module.rds.db_resource_id
  msk_cluster_arn        = module.msk.cluster_arn
  environment            = var.environment
}

# -----------------------------------------------------------------------------
# 3. EKS Cluster
# -----------------------------------------------------------------------------
module "eks" {
  source = "./modules/eks"

  name_prefix              = local.name_prefix
  cluster_version          = var.eks_cluster_version
  vpc_id                   = module.vpc.vpc_id
  private_subnet_ids       = module.vpc.private_subnet_ids
  system_instance_types    = var.eks_system_instance_types
  monitoring_instance_types = var.eks_monitoring_instance_types
  ml_instance_types        = var.eks_ml_instance_types
  app_instance_types       = var.eks_app_instance_types
  app_min_size             = var.eks_app_min_size
  app_max_size             = var.eks_app_max_size
  app_desired_size         = var.eks_app_desired_size
  enable_container_insights = var.enable_container_insights
  environment              = var.environment
}

# -----------------------------------------------------------------------------
# 4. RDS (PostgreSQL)
# -----------------------------------------------------------------------------
module "rds" {
  source = "./modules/rds"

  name_prefix            = local.name_prefix
  vpc_id                 = module.vpc.vpc_id
  isolated_subnet_ids    = module.vpc.isolated_subnet_ids
  instance_class         = var.rds_instance_class
  allocated_storage      = var.rds_allocated_storage
  max_allocated_storage  = var.rds_max_allocated_storage
  multi_az               = var.rds_multi_az
  backup_retention_period = var.rds_backup_retention_period
  db_name                = var.rds_db_name
  eks_security_group_id  = module.eks.cluster_primary_security_group_id
  environment            = var.environment
}

# -----------------------------------------------------------------------------
# 5. ElastiCache (Redis)
# -----------------------------------------------------------------------------
module "elasticache" {
  source = "./modules/elasticache"

  name_prefix           = local.name_prefix
  vpc_id                = module.vpc.vpc_id
  isolated_subnet_ids   = module.vpc.isolated_subnet_ids
  node_type             = var.redis_node_type
  num_cache_clusters    = var.redis_num_cache_clusters
  engine_version        = var.redis_engine_version
  eks_security_group_id = module.eks.cluster_primary_security_group_id
  environment           = var.environment
}

# -----------------------------------------------------------------------------
# 6. MSK (Kafka)
# -----------------------------------------------------------------------------
module "msk" {
  source = "./modules/msk"

  name_prefix           = local.name_prefix
  vpc_id                = module.vpc.vpc_id
  private_subnet_ids    = module.vpc.private_subnet_ids
  broker_instance_type  = var.msk_broker_instance_type
  number_of_broker_nodes = var.msk_number_of_broker_nodes
  kafka_version         = var.msk_kafka_version
  ebs_volume_size       = var.msk_ebs_volume_size
  eks_security_group_id = module.eks.cluster_primary_security_group_id
  environment           = var.environment
}

# -----------------------------------------------------------------------------
# 7. S3 Buckets
# -----------------------------------------------------------------------------
module "s3" {
  source = "./modules/s3"

  name_prefix   = local.name_prefix
  force_destroy = var.s3_force_destroy
  environment   = var.environment
}

# -----------------------------------------------------------------------------
# 8. CloudWatch Monitoring
# -----------------------------------------------------------------------------
module "monitoring" {
  source = "./modules/monitoring"

  name_prefix    = local.name_prefix
  eks_cluster_name = module.eks.cluster_name
  rds_identifier = module.rds.db_identifier
  msk_cluster_name = module.msk.cluster_name
  redis_replication_group_id = module.elasticache.replication_group_id
  alarm_email    = var.alarm_email
  environment    = var.environment
}
