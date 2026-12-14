# CDEBite raw data lake
resource "aws_s3_bucket" "datalake" {
  bucket = "cdebite-datalake-${data.aws_caller_identity.current.account_id}"

  force_destroy = false

  tags = {
    Name    = "CDEBite Data Lake"
    Purpose = "RawDataStorage"
  }
}

# Enable object versioning
resource "aws_s3_bucket_versioning" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  versioning_configuration {
    status = "Enabled"
  }
}

# Enable server-side encryption
resource "aws_s3_bucket_server_side_encryption_configuration" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Block all public access
resource "aws_s3_bucket_public_access_block" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Enforce bucket ownership and disable ACLs
resource "aws_s3_bucket_ownership_controls" "datalake" {
  bucket = aws_s3_bucket.datalake.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

# Output the data lake bucket name
output "datalake_bucket_name" {
  description = "Name of the CDEBite data lake bucket"
  value       = aws_s3_bucket.datalake.id
}

# Output the data lake bucket ARN
output "datalake_bucket_arn" {
  description = "ARN of the CDEBite data lake bucket"
  value       = aws_s3_bucket.datalake.arn
}