output "account_id" {
  description = "AWS account ID for the active deployment."
  value       = data.aws_caller_identity.current.account_id
}

output "region" {
  description = "AWS region for the active deployment."
  value       = data.aws_region.current.region
}

output "bronze_bucket_name" {
  description = "Name of the S3 bronze bucket."
  value       = aws_s3_bucket.this["bronze"].bucket
}

output "bronze_bucket_arn" {
  description = "ARN of the S3 bronze bucket."
  value       = aws_s3_bucket.this["bronze"].arn
}

output "staging_bucket_name" {
  description = "Name of the S3 staging bucket."
  value       = aws_s3_bucket.this["staging"].bucket
}

output "staging_bucket_arn" {
  description = "ARN of the S3 staging bucket."
  value       = aws_s3_bucket.this["staging"].arn
}

output "quarantine_bucket_name" {
  description = "Name of the S3 quarantine bucket."
  value       = aws_s3_bucket.this["quarantine"].bucket
}

output "quarantine_bucket_arn" {
  description = "ARN of the S3 quarantine bucket."
  value       = aws_s3_bucket.this["quarantine"].arn
}

output "lake_bucket_name" {
  description = "Name of the S3 Iceberg lake bucket."
  value       = aws_s3_bucket.this["lake"].bucket
}

output "lake_bucket_arn" {
  description = "ARN of the S3 Iceberg lake bucket."
  value       = aws_s3_bucket.this["lake"].arn
}

output "bucket_names" {
  description = "Map of bucket role to S3 bucket name."
  value = {
    for role, bucket in aws_s3_bucket.this : role => bucket.bucket
  }
}

output "bucket_arns" {
  description = "Map of bucket role to S3 bucket ARN."
  value = {
    for role, bucket in aws_s3_bucket.this : role => bucket.arn
  }
}

output "process_queue_url" {
  description = "URL of the process SQS queue."
  value       = aws_sqs_queue.main["process"].url
}

output "process_queue_arn" {
  description = "ARN of the process SQS queue."
  value       = aws_sqs_queue.main["process"].arn
}

output "process_dlq_url" {
  description = "URL of the process dead-letter queue."
  value       = aws_sqs_queue.dlq["process"].url
}

output "process_dlq_arn" {
  description = "ARN of the process dead-letter queue."
  value       = aws_sqs_queue.dlq["process"].arn
}

output "article_fetch_queue_url" {
  description = "URL of the article-fetch SQS queue."
  value       = aws_sqs_queue.main["article_fetch"].url
}

output "article_fetch_queue_arn" {
  description = "ARN of the article-fetch SQS queue."
  value       = aws_sqs_queue.main["article_fetch"].arn
}

output "article_fetch_dlq_url" {
  description = "URL of the article-fetch dead-letter queue."
  value       = aws_sqs_queue.dlq["article_fetch"].url
}

output "article_fetch_dlq_arn" {
  description = "ARN of the article-fetch dead-letter queue."
  value       = aws_sqs_queue.dlq["article_fetch"].arn
}

output "index_live_queue_url" {
  description = "URL of the index-live SQS queue."
  value       = aws_sqs_queue.main["index_live"].url
}

output "index_live_queue_arn" {
  description = "ARN of the index-live SQS queue."
  value       = aws_sqs_queue.main["index_live"].arn
}

output "index_live_dlq_url" {
  description = "URL of the index-live dead-letter queue."
  value       = aws_sqs_queue.dlq["index_live"].url
}

output "index_live_dlq_arn" {
  description = "ARN of the index-live dead-letter queue."
  value       = aws_sqs_queue.dlq["index_live"].arn
}

output "index_backfill_queue_url" {
  description = "URL of the index-backfill SQS queue."
  value       = aws_sqs_queue.main["index_backfill"].url
}

output "index_backfill_queue_arn" {
  description = "ARN of the index-backfill SQS queue."
  value       = aws_sqs_queue.main["index_backfill"].arn
}

output "index_backfill_dlq_url" {
  description = "URL of the index-backfill dead-letter queue."
  value       = aws_sqs_queue.dlq["index_backfill"].url
}

output "index_backfill_dlq_arn" {
  description = "ARN of the index-backfill dead-letter queue."
  value       = aws_sqs_queue.dlq["index_backfill"].arn
}

output "queue_urls" {
  description = "Map of logical queue name to SQS queue URL."
  value = {
    for name, q in aws_sqs_queue.main : name => q.url
  }
}

output "queue_arns" {
  description = "Map of logical queue name to SQS queue ARN."
  value = {
    for name, q in aws_sqs_queue.main : name => q.arn
  }
}

output "dlq_urls" {
  description = "Map of logical queue name to dead-letter queue URL."
  value = {
    for name, q in aws_sqs_queue.dlq : name => q.url
  }
}

output "dlq_arns" {
  description = "Map of logical queue name to dead-letter queue ARN."
  value = {
    for name, q in aws_sqs_queue.dlq : name => q.arn
  }
}

output "glue_database_name" {
  description = "Name of the AWS Glue Data Catalog database for silver tables."
  value       = aws_glue_catalog_database.silver.name
}

output "glue_database_arn" {
  description = "ARN of the AWS Glue Data Catalog database for silver tables."
  value       = aws_glue_catalog_database.silver.arn
}

output "iceberg_warehouse_uri" {
  description = "S3 warehouse URI passed to NSE_ICEBERG_WAREHOUSE for PyIceberg Glue catalog."
  value       = "s3://${aws_s3_bucket.this["lake"].bucket}/${aws_glue_catalog_database.silver.name}"
}

output "athena_workgroup_name" {
  description = "Name of the Athena workgroup used for daily Iceberg VACUUM maintenance."
  value       = aws_athena_workgroup.nse.name
}

output "vpc_id" {
  description = "ID of the dedicated VPC for the news-search-engine node."
  value       = aws_vpc.main.id
}

output "public_subnet_id" {
  description = "ID of the public subnet hosting the EC2 node."
  value       = aws_subnet.public.id
}

output "node_security_group_id" {
  description = "ID of the origin-locked security group attached to the EC2 node."
  value       = aws_security_group.node.id
}

output "node_instance_id" {
  description = "EC2 instance ID of the single news-search-engine node (used by make deploy / make tunnel)."
  value       = aws_instance.node.id
}

output "node_private_ip" {
  description = "Private IPv4 address of the EC2 node."
  value       = aws_instance.node.private_ip
}

output "node_public_ip" {
  description = "Egress-only public IPv4 address of the EC2 node."
  value       = aws_instance.node.public_ip
}

output "node_iam_role_arn" {
  description = "ARN of the IAM role attached to the EC2 node."
  value       = aws_iam_role.node.arn
}

output "node_instance_profile_name" {
  description = "Name of the IAM instance profile attached to the EC2 node."
  value       = aws_iam_instance_profile.node.name
}

output "ecr_repository_url" {
  description = "URL of the ECR repository for the news-search-engine container image."
  value       = aws_ecr_repository.app.repository_url
}

output "ecr_repository_name" {
  description = "Name of the ECR repository for the news-search-engine container image."
  value       = aws_ecr_repository.app.name
}

output "ssm_postgres_password_parameter" {
  description = "SSM Parameter Store name holding the generated Postgres password."
  value       = aws_ssm_parameter.postgres_password.name
}

output "ssm_ui_username_parameter" {
  description = "SSM Parameter Store name holding the UI HTTP Basic auth username."
  value       = aws_ssm_parameter.ui_basic_auth_username.name
}

output "ssm_ui_password_parameter" {
  description = "SSM Parameter Store name holding the generated UI HTTP Basic auth password."
  value       = aws_ssm_parameter.ui_basic_auth_password.name
}

output "ssm_origin_verify_secret_parameter" {
  description = "SSM Parameter Store name holding the CloudFront X-Origin-Verify secret."
  value       = aws_ssm_parameter.origin_verify_secret.name
}

output "cloudfront_domain_name" {
  description = "CloudFront distribution domain name (*.cloudfront.net) for public HTTPS access."
  value       = aws_cloudfront_distribution.public.domain_name
}

output "public_base_url" {
  description = "Public HTTPS base URL served by CloudFront."
  value       = "https://${aws_cloudfront_distribution.public.domain_name}"
}

output "sns_alerts_topic_arn" {
  description = "ARN of the SNS topic receiving CloudWatch and AWS Budget alerts."
  value       = aws_sns_topic.alerts.arn
}

output "log_group_names" {
  description = "Map of Compose service name to CloudWatch log group name."
  value = {
    for svc, lg in aws_cloudwatch_log_group.services : svc => lg.name
  }
}

output "ec2_auto_recovery_alarm_name" {
  description = "Name of the CloudWatch EC2 StatusCheckFailed_System auto-recovery alarm."
  value       = aws_cloudwatch_metric_alarm.ec2_auto_recovery.alarm_name
}

output "alarm_names" {
  description = "Names of all Tier-1 CloudWatch metric alarms."
  value = [
    aws_cloudwatch_metric_alarm.ec2_auto_recovery.alarm_name,
    aws_cloudwatch_metric_alarm.dlq_not_empty.alarm_name,
    aws_cloudwatch_metric_alarm.ingestion_stopped.alarm_name,
    aws_cloudwatch_metric_alarm.lake_behind.alarm_name,
    aws_cloudwatch_metric_alarm.recon_divergence.alarm_name,
    aws_cloudwatch_metric_alarm.api_5xx_rate.alarm_name,
  ]
}

output "weekly_budget_name" {
  description = "Name of the AWS Budget enforcing the $20/week ($80/month) cost ceiling."
  value       = aws_budgets_budget.weekly_ceiling.name
}
