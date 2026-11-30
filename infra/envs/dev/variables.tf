variable "alert_email" {
  description = "Email address for CloudWatch alarms and AWS Budget notifications."
  type        = string
  sensitive   = true

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.alert_email))
    error_message = "alert_email must be a valid email address."
  }
}

variable "aws_region" {
  description = "AWS region for all resources."
  type        = string
  default     = "eu-west-1"

  validation {
    condition     = var.aws_region == "eu-west-1"
    error_message = "Architecture hard limit: region must be eu-west-1."
  }
}

variable "project" {
  description = "Project identifier applied as resource prefix and tag."
  type        = string
  default     = "news-search-engine"
}

variable "environment" {
  description = "Deployment environment name."
  type        = string
  default     = "dev"
}

variable "staging_retention_days" {
  description = "Retention period in days for objects in the staging S3 bucket; must exceed the 72h tolerated lake outage window in docs/architecture.md section 6."
  type        = number
  default     = 7

  validation {
    condition     = var.staging_retention_days > 3 && floor(var.staging_retention_days) == var.staging_retention_days
    error_message = "staging_retention_days must be an integer strictly greater than 3 (above the 72h tolerated lake outage window in docs/architecture.md section 6)."
  }
}

variable "bucket_force_destroy" {
  description = "Allow Terraform to destroy non-empty S3 buckets on teardown (keep false in normal operation; set true only for intentional full teardown)."
  type        = bool
  default     = false
}

variable "glue_database_name" {
  description = "AWS Glue Data Catalog database name for silver Iceberg tables (matches Settings.iceberg_namespace in src/nse/config.py)."
  type        = string
  default     = "silver"

  validation {
    condition     = can(regex("^[a-z0-9_]{1,255}$", var.glue_database_name))
    error_message = "glue_database_name must be 1-255 lowercase alphanumeric or underscore characters."
  }
}
