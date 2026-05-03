resource "aws_s3_bucket" "artifacts" {
  bucket        = "${var.name_prefix}-artifacts-${var.aws_account_id}"
  force_destroy = true
  tags          = var.tags
}

resource "aws_s3_bucket_lifecycle_configuration" "artifacts" {
  bucket = aws_s3_bucket.artifacts.id
  rule {
    id     = "expire-flights"
    status = "Enabled"
    filter { prefix = "flights/" }
    expiration { days = var.artifact_retention_days }
  }
}

resource "aws_s3_bucket_public_access_block" "artifacts" {
  bucket                  = aws_s3_bucket.artifacts.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_cloudwatch_log_group" "service" {
  name              = "/codesandbox/service"
  retention_in_days = 7
  tags              = var.tags
}

resource "aws_cloudwatch_log_group" "sandbox" {
  name              = "/codesandbox/sandbox"
  retention_in_days = 7
  tags              = var.tags
}
