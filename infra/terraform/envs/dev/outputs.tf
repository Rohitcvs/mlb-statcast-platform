output "bronze_bucket" {
  value = module.bronze.name
}

output "warehouse_bucket" {
  value = module.warehouse.name
}

output "athena_results_bucket" {
  value = module.athena_results.name
}

output "glue_database" {
  value = module.catalog.database_name
}

output "athena_workgroup" {
  value = module.catalog.workgroup_name
}

output "pipeline_role_arn" {
  value = module.iam.pipeline_role_arn
}

output "analyst_role_arn" {
  value = module.iam.analyst_role_arn
}

output "ci_plan_role_arn" {
  description = "Set as the AWS_PLAN_ROLE_ARN repository variable in GitHub to turn on plans in CI."
  value       = module.iam.ci_plan_role_arn
}

output "pipeline_env" {
  description = "Environment for writing the Iceberg table through Glue with the existing loader / WAP code."
  value = {
    ICEBERG_CATALOG       = "glue"
    ICEBERG_TABLE         = "${module.catalog.database_name}.pitches"
    LAKEHOUSE_WAREHOUSE   = "s3://${module.warehouse.name}"
    LAKEHOUSE_AWS_REGION  = var.region
    LAKEHOUSE_AWS_PROFILE = "statcast-pipeline"
  }
}
