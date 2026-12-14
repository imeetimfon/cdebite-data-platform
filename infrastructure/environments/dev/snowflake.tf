# CDEBite Snowflake Database
resource "snowflake_database" "cdebite" {
  name    = "CDEBITE_DB"
  comment = "Central analytical database for CDEBite"
}

# CDEBite Compute Warehouse
resource "snowflake_warehouse" "cdebite" {
  name                = "CDEBITE_WH"
  warehouse_type      = "STANDARD"
  warehouse_size      = "XSMALL"
  auto_suspend        = 60
  auto_resume         = true
  initially_suspended = true

  comment = "Compute warehouse for CDEBite data pipelines"
}

# Raw Data Schema
resource "snowflake_schema" "raw" {
  database = snowflake_database.cdebite.name
  name     = "RAW"
  comment  = "Source-aligned data loaded from the S3 data lake"
}

# Staging Schema
resource "snowflake_schema" "staging" {
  database = snowflake_database.cdebite.name
  name     = "STAGING"
  comment  = "Cleaned and standardized dbt models"
}

# Intermediate Schema
resource "snowflake_schema" "intermediate" {
  database = snowflake_database.cdebite.name
  name     = "INTERMEDIATE"
  comment  = "Integrated datasets and intermediate business logic"
}

# Analytical Data Marts Schema
resource "snowflake_schema" "marts" {
  database = snowflake_database.cdebite.name
  name     = "MARTS"
  comment  = "Dimensional models and business analytical datasets"
}

# Infrastructure Outputs
output "snowflake_database_name" {
  description = "CDEBite analytical database"
  value       = snowflake_database.cdebite.name
}

output "snowflake_warehouse_name" {
  description = "CDEBite compute warehouse"
  value       = snowflake_warehouse.cdebite.name
}