terraform {
  required_version = ">= 1.10.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }

    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.0"
    }
  }
}

# AWS Provider Configuration
provider "aws" {
  region  = "eu-central-1"
  profile = "cdebite-dev"

  allowed_account_ids = ["454199085321"]

  default_tags {
    tags = {
      Project     = "CDEBite"
      Environment = "dev"
      ManagedBy   = "Terraform"
      Owner       = "DataEngineering"
    }
  }
}

# Snowflake Provider Configuration
provider "snowflake" {
  organization_name = "ODBYFFN"
  account_name      = "BS71738"
  user              = "CDEBITE_TERRAFORM_SVC"
  role              = "CDEBITE_TERRAFORM_ROLE"
  authenticator     = "SNOWFLAKE_JWT"

  private_key = file(pathexpand(
    "~/.snowflake/keys/cdebite_terraform_key.pem"
  ))
}

# Retrieve Current AWS Account Identity
data "aws_caller_identity" "current" {}