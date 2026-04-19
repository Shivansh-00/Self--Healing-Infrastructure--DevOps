# =============================================================================
# IAM Module — Outputs
# =============================================================================

output "metrics_collector_role_arn" {
  description = "IRSA role ARN for the metrics-collector service"
  value       = aws_iam_role.metrics_collector.arn
}

output "anomaly_detector_role_arn" {
  description = "IRSA role ARN for the anomaly-detector service"
  value       = aws_iam_role.anomaly_detector.arn
}

output "healing_controller_role_arn" {
  description = "IRSA role ARN for the healing-controller service"
  value       = aws_iam_role.healing_controller.arn
}

output "api_gateway_role_arn" {
  description = "IRSA role ARN for the api-gateway service"
  value       = aws_iam_role.api_gateway.arn
}

output "notification_service_role_arn" {
  description = "IRSA role ARN for the notification-service"
  value       = aws_iam_role.notification_service.arn
}

output "cost_optimizer_role_arn" {
  description = "IRSA role ARN for the cost-optimizer service"
  value       = aws_iam_role.cost_optimizer.arn
}
