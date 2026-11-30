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
