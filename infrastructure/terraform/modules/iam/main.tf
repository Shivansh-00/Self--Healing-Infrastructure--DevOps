# =============================================================================
# IAM Module — IRSA roles for each microservice
# =============================================================================
# Each service gets fine-grained IAM permissions via Kubernetes service accounts
# bound to IAM roles through EKS OIDC (IAM Roles for Service Accounts).
# =============================================================================

locals {
  oidc_provider = var.eks_oidc_provider_url
  namespace     = "self-healing"
}

# ---------------------------------------------------------------------------
# Helper: IRSA trust policy generator
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "irsa_trust" {
  for_each = toset([
    "metrics-collector",
    "anomaly-detector",
    "healing-controller",
    "api-gateway",
    "notification-service",
    "cost-optimizer",
  ])

  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    effect  = "Allow"

    principals {
      type        = "Federated"
      identifiers = [var.eks_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_provider}:sub"
      values   = ["system:serviceaccount:${local.namespace}:${each.key}"]
    }

    condition {
      test     = "StringEquals"
      variable = "${local.oidc_provider}:aud"
      values   = ["sts.amazonaws.com"]
    }
  }
}

# =============================================================================
# 1. Metrics Collector — CloudWatch read, MSK produce
# =============================================================================
resource "aws_iam_role" "metrics_collector" {
  name               = "${var.name_prefix}-metrics-collector"
  assume_role_policy = data.aws_iam_policy_document.irsa_trust["metrics-collector"].json

  tags = { Name = "${var.name_prefix}-metrics-collector", Service = "metrics-collector" }
}

resource "aws_iam_role_policy" "metrics_collector" {
  name = "${var.name_prefix}-metrics-collector"
  role = aws_iam_role.metrics_collector.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "CloudWatchRead"
        Effect = "Allow"
        Action = [
          "cloudwatch:GetMetricData",
          "cloudwatch:GetMetricStatistics",
          "cloudwatch:ListMetrics",
          "cloudwatch:DescribeAlarms"
        ]
        Resource = "*"
      },
      {
        Sid    = "KafkaProduce"
        Effect = "Allow"
        Action = [
          "kafka-cluster:Connect",
          "kafka-cluster:WriteData",
          "kafka-cluster:DescribeTopic",
          "kafka-cluster:CreateTopic"
        ]
        Resource = [var.msk_cluster_arn, "${var.msk_cluster_arn}/*"]
      }
    ]
  })
}

# =============================================================================
# 2. Anomaly Detector — S3 read (models), MSK consume/produce
# =============================================================================
resource "aws_iam_role" "anomaly_detector" {
  name               = "${var.name_prefix}-anomaly-detector"
  assume_role_policy = data.aws_iam_policy_document.irsa_trust["anomaly-detector"].json

  tags = { Name = "${var.name_prefix}-anomaly-detector", Service = "anomaly-detector" }
}

resource "aws_iam_role_policy" "anomaly_detector" {
  name = "${var.name_prefix}-anomaly-detector"
  role = aws_iam_role.anomaly_detector.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "S3ModelRead"
        Effect = "Allow"
        Action = [
          "s3:GetObject",
          "s3:ListBucket"
        ]
        Resource = [
          var.s3_model_bucket_arn,
          "${var.s3_model_bucket_arn}/*"
        ]
      },
      {
        Sid    = "KafkaConsumeAndProduce"
        Effect = "Allow"
        Action = [
          "kafka-cluster:Connect",
          "kafka-cluster:ReadData",
          "kafka-cluster:WriteData",
          "kafka-cluster:DescribeTopic",
          "kafka-cluster:DescribeGroup"
        ]
        Resource = [var.msk_cluster_arn, "${var.msk_cluster_arn}/*"]
      }
    ]
  })
}

# =============================================================================
# 3. Healing Controller — Full K8s (via RBAC), S3 logs, MSK consume
# =============================================================================
resource "aws_iam_role" "healing_controller" {
  name               = "${var.name_prefix}-healing-controller"
  assume_role_policy = data.aws_iam_policy_document.irsa_trust["healing-controller"].json

  tags = { Name = "${var.name_prefix}-healing-controller", Service = "healing-controller" }
}

resource "aws_iam_role_policy" "healing_controller" {
  name = "${var.name_prefix}-healing-controller"
  role = aws_iam_role.healing_controller.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "S3Logs"
        Effect = "Allow"
        Action = [
          "s3:PutObject",
          "s3:GetObject"
        ]
        Resource = [
          "${var.s3_logs_bucket_arn}/healing-actions/*"
        ]
      },
      {
        Sid    = "KafkaConsume"
        Effect = "Allow"
        Action = [
          "kafka-cluster:Connect",
          "kafka-cluster:ReadData",
          "kafka-cluster:WriteData",
          "kafka-cluster:DescribeTopic",
          "kafka-cluster:DescribeGroup"
        ]
        Resource = [var.msk_cluster_arn, "${var.msk_cluster_arn}/*"]
      },
      {
        Sid    = "SecretsManagerRead"
        Effect = "Allow"
        Action = [
          "secretsmanager:GetSecretValue"
        ]
        Resource = ["arn:aws:secretsmanager:*:*:secret:${var.name_prefix}-*"]
      }
    ]
  })
}

# =============================================================================
# 4. API Gateway — CloudWatch read, minimal AWS access
# =============================================================================
resource "aws_iam_role" "api_gateway" {
  name               = "${var.name_prefix}-api-gateway"
  assume_role_policy = data.aws_iam_policy_document.irsa_trust["api-gateway"].json

  tags = { Name = "${var.name_prefix}-api-gateway", Service = "api-gateway" }
}

resource "aws_iam_role_policy" "api_gateway" {
  name = "${var.name_prefix}-api-gateway"
  role = aws_iam_role.api_gateway.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "CloudWatchRead"
        Effect = "Allow"
        Action = [
          "cloudwatch:GetMetricData",
          "cloudwatch:DescribeAlarms"
        ]
        Resource = "*"
      }
    ]
  })
}

# =============================================================================
# 5. Notification Service — SES send, SNS publish
# =============================================================================
resource "aws_iam_role" "notification_service" {
  name               = "${var.name_prefix}-notification-service"
  assume_role_policy = data.aws_iam_policy_document.irsa_trust["notification-service"].json

  tags = { Name = "${var.name_prefix}-notification-service", Service = "notification-service" }
}

resource "aws_iam_role_policy" "notification_service" {
  name = "${var.name_prefix}-notification-service"
  role = aws_iam_role.notification_service.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "SESSend"
        Effect = "Allow"
        Action = [
          "ses:SendEmail",
          "ses:SendRawEmail"
        ]
        Resource = "*"
      },
      {
        Sid    = "SNSPublish"
        Effect = "Allow"
        Action = [
          "sns:Publish"
        ]
        Resource = "arn:aws:sns:*:*:${var.name_prefix}-*"
      },
      {
        Sid    = "KafkaConsume"
        Effect = "Allow"
        Action = [
          "kafka-cluster:Connect",
          "kafka-cluster:ReadData",
          "kafka-cluster:DescribeTopic",
          "kafka-cluster:DescribeGroup"
        ]
        Resource = [var.msk_cluster_arn, "${var.msk_cluster_arn}/*"]
      }
    ]
  })
}

# =============================================================================
# 6. Cost Optimizer — Cost Explorer, Pricing, EC2 describe
# =============================================================================
resource "aws_iam_role" "cost_optimizer" {
  name               = "${var.name_prefix}-cost-optimizer"
  assume_role_policy = data.aws_iam_policy_document.irsa_trust["cost-optimizer"].json

  tags = { Name = "${var.name_prefix}-cost-optimizer", Service = "cost-optimizer" }
}

resource "aws_iam_role_policy" "cost_optimizer" {
  name = "${var.name_prefix}-cost-optimizer"
  role = aws_iam_role.cost_optimizer.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "CostExplorer"
        Effect = "Allow"
        Action = [
          "ce:GetCostAndUsage",
          "ce:GetCostForecast",
          "ce:GetReservationUtilization",
          "ce:GetSavingsPlansUtilization"
        ]
        Resource = "*"
      },
      {
        Sid    = "EC2Describe"
        Effect = "Allow"
        Action = [
          "ec2:DescribeInstances",
          "ec2:DescribeVolumes",
          "ec2:DescribeSnapshots"
        ]
        Resource = "*"
      },
      {
        Sid    = "Pricing"
        Effect = "Allow"
        Action = [
          "pricing:GetProducts"
        ]
        Resource = "*"
      }
    ]
  })
}
