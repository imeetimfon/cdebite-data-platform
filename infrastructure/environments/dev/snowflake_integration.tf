# Snowflake S3 Read-Only Access Policy
data "aws_iam_policy_document" "snowflake_s3_access" {

  statement {
    sid    = "AllowBucketLocation"
    effect = "Allow"

    actions = [
      "s3:GetBucketLocation"
    ]

    resources = [
      aws_s3_bucket.datalake.arn
    ]
  }

  statement {
    sid    = "AllowRawPrefixListing"
    effect = "Allow"

    actions = [
      "s3:ListBucket"
    ]

    resources = [
      aws_s3_bucket.datalake.arn
    ]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"

      values = [
        "raw/",
        "raw/*"
      ]
    }
  }

  statement {
    sid    = "AllowRawObjectRead"
    effect = "Allow"

    actions = [
      "s3:GetObject",
      "s3:GetObjectVersion"
    ]

    resources = [
      "${aws_s3_bucket.datalake.arn}/raw/*"
    ]
  }
}

# Final Snowflake IAM Trust Policy
data "aws_iam_policy_document" "snowflake_final_trust" {
  statement {
    sid     = "AllowSnowflakeAssumeRole"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type = "AWS"

      identifiers = [
        "arn:aws:iam::740021355567:user/bo3f2000-s"
      ]
    }

    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"

      values = [
        "UN69562_SFCRole=82_FDAh+n0TurPtxRmdmurkoM1HJUw="
      ]
    }
  }
}

# Snowflake Storage Integration IAM Role
resource "aws_iam_role" "snowflake_storage" {
  name                 = "CDEBiteSnowflakeStorageRole"
  description          = "Read-only S3 access for Snowflake"
  assume_role_policy   = data.aws_iam_policy_document.snowflake_final_trust.json
  max_session_duration = 3600

  tags = {
    Purpose = "SnowflakeStorageIntegration"
  }
}

# Attach the S3 Read-Only Permissions
resource "aws_iam_role_policy" "snowflake_s3_access" {
  name   = "CDEBiteSnowflakeS3ReadOnly"
  role   = aws_iam_role.snowflake_storage.id
  policy = data.aws_iam_policy_document.snowflake_s3_access.json
}

# IAM Role ARN Output
output "snowflake_storage_role_arn" {
  description = "AWS IAM role ARN for Snowflake storage integration"
  value       = aws_iam_role.snowflake_storage.arn
}

# Snowflake Storage Integration for Amazon S3
resource "snowflake_storage_integration_aws" "cdebite" {
  name             = "CDEBITE_S3_INTEGRATION"
  enabled          = true
  storage_provider = "S3"

  storage_aws_role_arn = aws_iam_role.snowflake_storage.arn

  storage_allowed_locations = [
    "s3://${aws_s3_bucket.datalake.bucket}/raw/"
  ]

  comment = "Read-only integration with the CDEBite S3 data lake"

  depends_on = [
    aws_iam_role_policy.snowflake_s3_access
  ]
}

# Snowflake Storage Integration Output
output "snowflake_storage_integration_name" {
  description = "Snowflake S3 storage integration name"
  value       = snowflake_storage_integration_aws.cdebite.name
}

# Snowflake Parquet File Format
resource "snowflake_file_format_parquet" "cdebite" {
  name     = "CDEBITE_PARQUET_FORMAT"
  database = snowflake_database.cdebite.name
  schema   = snowflake_schema.raw.name

  compression      = "AUTO"
  use_logical_type = "true"
  binary_as_text   = "false"

  comment = "Parquet file format for CDEBite raw datasets"
}

# Snowflake External S3 Stage
resource "snowflake_stage_external_s3" "cdebite" {
  name     = "CDEBITE_S3_STAGE"
  database = snowflake_database.cdebite.name
  schema   = snowflake_schema.raw.name

  url = "s3://${aws_s3_bucket.datalake.bucket}/raw/"

  storage_integration = snowflake_storage_integration_aws.cdebite.name

  file_format {
    format_name = snowflake_file_format_parquet.cdebite.fully_qualified_name
  }

  comment = "External stage for CDEBite raw Parquet datasets"
}

# External Stage Output
output "snowflake_external_stage_name" {
  description = "Fully qualified Snowflake external stage name"
  value       = snowflake_stage_external_s3.cdebite.fully_qualified_name
}

# Parquet File Format Output
output "snowflake_parquet_format_name" {
  description = "Fully qualified Snowflake Parquet file format"
  value       = snowflake_file_format_parquet.cdebite.fully_qualified_name
}