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

resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "nse-dlq-not-empty"
  alarm_description   = "Any SQS dead-letter queue has visible messages for 5 minutes (docs/architecture.md §6)."
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 5
  threshold           = 0
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "total_dlq_visible"
    expression  = "m_process + m_article_fetch + m_index_live + m_index_backfill"
    label       = "TotalVisibleMessagesAcrossDLQs"
    return_data = true
  }

  dynamic "metric_query" {
    for_each = aws_sqs_queue.dlq
    content {
      id          = "m_${metric_query.key}"
      return_data = false

      metric {
        metric_name = "ApproximateNumberOfMessagesVisible"
        namespace   = "AWS/SQS"
        period      = 60
        stat        = "Maximum"
        dimensions = {
          QueueName = metric_query.value.name
        }
      }
    }
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = {
    Name = "nse-dlq-not-empty"
  }
}

resource "aws_cloudwatch_metric_alarm" "ingestion_stopped" {
  alarm_name          = "nse-ingestion-stopped"
  alarm_description   = "Live article indexing stopped (articles_indexed <= 0 over 30 minutes; docs/architecture.md §6)."
  namespace           = "NewsSearchEngine"
  metric_name         = "articles_indexed"
  statistic           = "Sum"
  period              = 1800
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "LessThanOrEqualToThreshold"
  treat_missing_data  = "breaching"

  dimensions = {
    ingest_path = "live"
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = {
    Name = "nse-ingestion-stopped"
  }
}

resource "aws_cloudwatch_metric_alarm" "lake_behind" {
  alarm_name          = "nse-lake-behind"
  alarm_description   = "Iceberg lake watermark lag > 6h or lake_gap = 1 (docs/architecture.md §6)."
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  threshold           = 1
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "lake_behind"
    expression  = "IF(lag > 6 OR gap >= 1, 1, 0)"
    label       = "LakeBehindOrGap"
    return_data = true
  }

  metric_query {
    id          = "lag"
    return_data = false

    metric {
      metric_name = "lake_watermark_lag_hours"
      namespace   = "NewsSearchEngine"
      period      = 300
      stat        = "Maximum"
    }
  }

  metric_query {
    id          = "gap"
    return_data = false

    metric {
      metric_name = "lake_gap"
      namespace   = "NewsSearchEngine"
      period      = 300
      stat        = "Maximum"
    }
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = {
    Name = "nse-lake-behind"
  }
}

resource "aws_cloudwatch_metric_alarm" "recon_divergence" {
  alarm_name          = "nse-recon-divergence"
  alarm_description   = "Hourly reconciliation tie-out divergence detected (recon_divergence >= 1; docs/architecture.md §6)."
  namespace           = "NewsSearchEngine"
  metric_name         = "recon_divergence"
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = {
    Name = "nse-recon-divergence"
  }
}

resource "aws_cloudwatch_metric_alarm" "api_5xx_rate" {
  alarm_name          = "nse-api-5xx-rate"
  alarm_description   = "API HTTP 5xx error rate exceeded 5% over 10 minutes (docs/architecture.md §6)."
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  threshold           = 5
  treat_missing_data  = "notBreaching"

  metric_query {
    id          = "rate_5xx"
    expression  = "IF(req > 0, 100 * err / req, 0)"
    label       = "Api5xxRatePercent"
    return_data = true
  }

  metric_query {
    id          = "req"
    return_data = false

    metric {
      metric_name = "api_requests"
      namespace   = "NewsSearchEngine"
      period      = 600
      stat        = "Sum"
    }
  }

  metric_query {
    id          = "err"
    return_data = false

    metric {
      metric_name = "api_5xx_errors"
      namespace   = "NewsSearchEngine"
      period      = 600
      stat        = "Sum"
    }
  }

  alarm_actions = [aws_sns_topic.alerts.arn]
  ok_actions    = [aws_sns_topic.alerts.arn]

  tags = {
    Name = "nse-api-5xx-rate"
  }
}
