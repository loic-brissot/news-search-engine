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
