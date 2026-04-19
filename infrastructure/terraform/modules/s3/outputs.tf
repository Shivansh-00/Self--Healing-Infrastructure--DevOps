output "model_bucket_name" {
  description = "S3 bucket name for ML model artifacts"
  value       = aws_s3_bucket.models.id
}

output "model_bucket_arn" {
  description = "S3 bucket ARN for ML model artifacts"
  value       = aws_s3_bucket.models.arn
}

output "logs_bucket_name" {
  description = "S3 bucket name for centralized logs"
  value       = aws_s3_bucket.logs.id
}

output "logs_bucket_arn" {
  description = "S3 bucket ARN for centralized logs"
  value       = aws_s3_bucket.logs.arn
}

output "backups_bucket_name" {
  description = "S3 bucket name for backups"
  value       = aws_s3_bucket.backups.id
}

output "backups_bucket_arn" {
  description = "S3 bucket ARN for backups"
  value       = aws_s3_bucket.backups.arn
}
