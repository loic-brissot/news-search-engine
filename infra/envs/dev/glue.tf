resource "aws_glue_catalog_database" "silver" {
  name         = var.glue_database_name
  description  = "Iceberg silver tables catalog database for news-search-engine."
  location_uri = "s3://${aws_s3_bucket.this["lake"].bucket}/${var.glue_database_name}/"
}

resource "aws_athena_workgroup" "nse" {
  name          = "nse"
  description   = "Athena workgroup for daily Iceberg VACUUM maintenance."
  force_destroy = var.bucket_force_destroy

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false

    result_configuration {
      output_location = "s3://${aws_s3_bucket.this["lake"].bucket}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  tags = {
    Name = "nse"
  }
}
