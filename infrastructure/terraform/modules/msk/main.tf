# =============================================================================
# MSK Module — Amazon Managed Streaming for Apache Kafka
# =============================================================================
# 3-broker cluster with TLS encryption, SASL/SCRAM auth, and JMX monitoring
# =============================================================================

# ---------------------------------------------------------------------------
# Security Group
# ---------------------------------------------------------------------------
resource "aws_security_group" "msk" {
  name_prefix = "${var.name_prefix}-msk-"
  description = "MSK Kafka security group"
  vpc_id      = var.vpc_id

  # Kafka broker (plaintext — internal only)
  ingress {
    description     = "Kafka TLS from EKS"
    from_port       = 9094
    to_port         = 9094
    protocol        = "tcp"
    security_groups = [var.eks_security_group_id]
  }

  # Kafka SASL/SCRAM
  ingress {
    description     = "Kafka SASL from EKS"
    from_port       = 9096
    to_port         = 9096
    protocol        = "tcp"
    security_groups = [var.eks_security_group_id]
  }

  # ZooKeeper (internal)
  ingress {
    description     = "ZooKeeper from EKS"
    from_port       = 2181
    to_port         = 2181
    protocol        = "tcp"
    security_groups = [var.eks_security_group_id]
  }

  # JMX monitoring
  ingress {
    description     = "JMX from EKS"
    from_port       = 11001
    to_port         = 11002
    protocol        = "tcp"
    security_groups = [var.eks_security_group_id]
  }

  # Inter-broker communication
  ingress {
    description = "Inter-broker"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    self        = true
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = {
    Name = "${var.name_prefix}-msk-sg"
  }

  lifecycle {
    create_before_destroy = true
  }
}

# ---------------------------------------------------------------------------
# KMS Key for encryption at rest
# ---------------------------------------------------------------------------
resource "aws_kms_key" "msk" {
  description             = "MSK encryption key for ${var.name_prefix}"
  deletion_window_in_days = 7
  enable_key_rotation     = true

  tags = {
    Name = "${var.name_prefix}-msk-kms"
  }
}

# ---------------------------------------------------------------------------
# CloudWatch Log Group for broker logs
# ---------------------------------------------------------------------------
resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/${var.name_prefix}"
  retention_in_days = 14

  tags = {
    Name = "${var.name_prefix}-msk-logs"
  }
}

# ---------------------------------------------------------------------------
# MSK Configuration
# ---------------------------------------------------------------------------
resource "aws_msk_configuration" "main" {
  name              = "${var.name_prefix}-msk-config"
  kafka_versions    = [var.kafka_version]
  description       = "MSK configuration for ${var.name_prefix}"

  server_properties = <<-PROPERTIES
    auto.create.topics.enable=false
    default.replication.factor=3
    min.insync.replicas=2
    num.io.threads=8
    num.network.threads=5
    num.partitions=6
    num.replica.fetchers=2
    replica.lag.time.max.ms=30000
    socket.receive.buffer.bytes=102400
    socket.request.max.bytes=104857600
    socket.send.buffer.bytes=102400
    unclean.leader.election.enable=false
    zookeeper.session.timeout.ms=18000
    log.retention.hours=168
    log.retention.bytes=-1
    log.segment.bytes=1073741824
    message.max.bytes=10485760
    compression.type=lz4
  PROPERTIES
}

# ---------------------------------------------------------------------------
# MSK Cluster
# ---------------------------------------------------------------------------
resource "aws_msk_cluster" "main" {
  cluster_name           = "${var.name_prefix}-kafka"
  kafka_version          = var.kafka_version
  number_of_broker_nodes = var.number_of_broker_nodes

  configuration_info {
    arn      = aws_msk_configuration.main.arn
    revision = aws_msk_configuration.main.latest_revision
  }

  broker_node_group_info {
    instance_type  = var.broker_instance_type
    client_subnets = var.private_subnet_ids

    storage_info {
      ebs_storage_info {
        volume_size = var.ebs_volume_size

        provisioned_throughput {
          enabled           = var.environment == "prod"
          volume_throughput  = var.environment == "prod" ? 250 : null
        }
      }
    }

    security_groups = [aws_security_group.msk.id]
  }

  encryption_info {
    encryption_at_rest_kms_key_arn = aws_kms_key.msk.arn

    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
  }

  open_monitoring {
    prometheus {
      jmx_exporter {
        enabled_in_broker = true
      }
      node_exporter {
        enabled_in_broker = true
      }
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
    }
  }

  tags = {
    Name = "${var.name_prefix}-kafka"
  }
}
