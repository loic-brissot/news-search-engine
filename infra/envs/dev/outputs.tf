output "account_id" {
  description = "AWS account ID for the active deployment."
  value       = data.aws_caller_identity.current.account_id
}

output "region" {
  description = "AWS region for the active deployment."
  value       = data.aws_region.current.region
}
