resource "aws_glue_catalog_database" "silver" {
  name         = var.glue_database_name
  description  = "Iceberg silver tables catalog database for news-search-engine."
  location_uri = "s3://${aws_s3_bucket.this["lake"].bucket}/${var.glue_database_name}/"
}
