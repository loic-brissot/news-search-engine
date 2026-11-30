data "aws_caller_identity" "current" {}

data "aws_region" "current" {}

check "inputs" {
  assert {
    condition     = length(var.alert_email) > 0 && var.project == "news-search-engine" && length(var.environment) > 0
    error_message = "Required deployment inputs must be non-empty."
  }
}
