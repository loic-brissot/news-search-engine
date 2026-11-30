locals {
  compose_log_services = toset([
    "migrate",
    "feed-poller",
    "article-fetcher",
    "processor",
    "indexer",
    "lake-committer",
    "api",
    "postgres",
    "backfill",
  ])
}

# trivy:ignore:AVD-AWS-0017 Tier-1 uses default CloudWatch Logs encryption ($0) instead of a paid KMS CMK per docs/architecture.md §8.
resource "aws_cloudwatch_log_group" "services" {
  for_each = local.compose_log_services

  name              = "/nse/${each.key}"
  retention_in_days = 14

  tags = {
    Name    = "/nse/${each.key}"
    service = each.key
  }
}

# trivy:ignore:AVD-AWS-0095 Tier-1 avoids a paid KMS CMK ($1/mo) and cannot use alias/aws/sns because CloudWatch Alarms and AWS Budgets cannot publish to topics encrypted with the AWS-managed SNS key.
resource "aws_sns_topic" "alerts" {
  name = "nse-alerts"

  tags = {
    Name = "nse-alerts"
  }
}

resource "aws_sns_topic_subscription" "alert_email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_cloudwatch_metric_alarm" "ec2_auto_recovery" {
  alarm_name          = "nse-ec2-auto-recovery"
  alarm_description   = "Auto-recover the EC2 node on system status check failure (docs/architecture.md §6)."
  namespace           = "AWS/EC2"
  metric_name         = "StatusCheckFailed_System"
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 2
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "missing"

  dimensions = {
    InstanceId = aws_instance.node.id
  }

  alarm_actions = [
    "arn:aws:automate:${data.aws_region.current.region}:ec2:recover",
    aws_sns_topic.alerts.arn,
  ]
  ok_actions = [aws_sns_topic.alerts.arn]

  tags = {
    Name = "nse-ec2-auto-recovery"
  }
}
