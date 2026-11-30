locals {
  bucket_suffix = "${data.aws_caller_identity.current.account_id}-${data.aws_region.current.region}"

  buckets = {
    bronze = {
      name           = "nse-bronze-${local.bucket_suffix}"
      retention_days = 30
    }
    staging = {
      name           = "nse-staging-${local.bucket_suffix}"
      retention_days = var.staging_retention_days
    }
    quarantine = {
      name           = "nse-quarantine-${local.bucket_suffix}"
      retention_days = 30
    }
    lake = {
      name           = "nse-lake-${local.bucket_suffix}"
      retention_days = null
    }
  }
}

resource "aws_s3_bucket" "this" {
  for_each = local.buckets

  bucket        = each.value.name
  force_destroy = var.bucket_force_destroy

  tags = {
    Name = each.value.name
    role = each.key
  }
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# trivy:ignore:AVD-AWS-0132 Tier-1 deliberately uses SSE-S3 (AES256) per docs/architecture.md §7 and TASK-16 AC #1; KMS CMK is avoided for §8 cost control.
resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
    bucket_key_enabled = true
  }
}

data "aws_iam_policy_document" "bucket_tls_only" {
  for_each = local.buckets

  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    resources = [
      aws_s3_bucket.this[each.key].arn,
      "${aws_s3_bucket.this[each.key].arn}/*",
    ]

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "this" {
  for_each = local.buckets

  bucket = aws_s3_bucket.this[each.key].id
  policy = data.aws_iam_policy_document.bucket_tls_only[each.key].json

  depends_on = [aws_s3_bucket_public_access_block.this]
}

resource "aws_s3_bucket_lifecycle_configuration" "expiring" {
  for_each = {
    for key, cfg in local.buckets : key => cfg
    if cfg.retention_days != null
  }

  bucket = aws_s3_bucket.this[each.key].id

  rule {
    id     = "expire-objects"
    status = "Enabled"

    filter {}

    expiration {
      days = each.value.retention_days
    }
  }

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.this["lake"].id

  rule {
    id     = "expire-ctl-dumps"
    status = "Enabled"

    filter {
      prefix = "ctl-dumps/"
    }

    expiration {
      days = 7
    }
  }

  rule {
    id     = "expire-athena-results"
    status = "Enabled"

    filter {
      prefix = "athena-results/"
    }

    expiration {
      days = 7
    }
  }

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

resource "aws_s3_bucket_notification" "staging" {
  bucket = aws_s3_bucket.this["staging"].id

  queue {
    id            = "staging-live-to-index-live"
    queue_arn     = aws_sqs_queue.main["index_live"].arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "staging/v1/path%3Dlive/"
  }

  queue {
    id            = "staging-backfill-to-index-backfill"
    queue_arn     = aws_sqs_queue.main["index_backfill"].arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "staging/v1/path%3Dbackfill/"
  }

  depends_on = [aws_sqs_queue_policy.staging_s3_events]
}
