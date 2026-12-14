data "snowflake_warehouses" "connectivity_test" {
  like          = "CDEBITE%"
  with_describe = false
}