locals {
  queues = {
    process = {
      name                       = "nse-process"
      visibility_timeout_seconds = 300
    }
    article_fetch = {
      name                       = "nse-article-fetch"
      visibility_timeout_seconds = 180
    }
    index_live = {
      name                       = "nse-index-live"
      visibility_timeout_seconds = 180
    }
    index_backfill = {
      name                       = "nse-index-backfill"
      visibility_timeout_seconds = 180
    }
  }

  staging_event_queues = {
    index_live     = local.queues.index_live
    index_backfill = local.queues.index_backfill
  }
}

resource "aws_sqs_queue" "dlq" {
  for_each = local.queues

  name                      = "${each.value.name}-dlq"
  message_retention_seconds = 1209600
  receive_wait_time_seconds = 20
  sqs_managed_sse_enabled   = true

  tags = {
    Name = "${each.value.name}-dlq"
    role = "dlq"
  }
}

resource "aws_sqs_queue" "main" {
  for_each = local.queues

  name                       = each.value.name
  visibility_timeout_seconds = each.value.visibility_timeout_seconds
  message_retention_seconds  = 604800
  receive_wait_time_seconds  = 20
  sqs_managed_sse_enabled    = true

  tags = {
    Name = each.value.name
    role = "queue"
  }
}

resource "aws_sqs_queue_redrive_policy" "main" {
  for_each = local.queues

  queue_url = aws_sqs_queue.main[each.key].id
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq[each.key].arn
    maxReceiveCount     = 5
  })
}

resource "aws_sqs_queue_redrive_allow_policy" "dlq" {
  for_each = local.queues

  queue_url = aws_sqs_queue.dlq[each.key].id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.main[each.key].arn]
  })
}

data "aws_iam_policy_document" "staging_s3_to_sqs" {
  for_each = local.staging_event_queues

  statement {
    sid     = "AllowStagingBucketNotifications"
    effect  = "Allow"
    actions = ["sqs:SendMessage"]

    principals {
      type        = "Service"
      identifiers = ["s3.amazonaws.com"]
    }

    resources = [aws_sqs_queue.main[each.key].arn]

    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_s3_bucket.this["staging"].arn]
    }

    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [data.aws_caller_identity.current.account_id]
    }
  }
}

resource "aws_sqs_queue_policy" "staging_s3_events" {
  for_each = local.staging_event_queues

  queue_url = aws_sqs_queue.main[each.key].id
  policy    = data.aws_iam_policy_document.staging_s3_to_sqs[each.key].json
}
