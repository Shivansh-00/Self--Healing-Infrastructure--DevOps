# =============================================================================
# Monitoring Module — Outputs
# =============================================================================

output "alarm_topic_arn" {
  description = "SNS topic ARN for infrastructure alarms"
  value       = aws_sns_topic.alarms.arn
}

output "dashboard_name" {
  description = "CloudWatch dashboard name"
  value       = aws_cloudwatch_dashboard.infrastructure.dashboard_name
}
