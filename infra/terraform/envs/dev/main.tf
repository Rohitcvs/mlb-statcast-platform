# The project's AWS stack: storage, the Iceberg catalog, IAM roles and a cost budget. Everything here is billed
# per use (S3 storage and requests, Glue catalog requests, Athena bytes scanned), so an idle stack costs
# fractions of a cent a month. Nothing runs continuously: no compute, no NAT gateway, no managed Airflow.
#
#   terraform -chdir=infra/terraform/envs/dev init -backend-config=backend.hcl
#   terraform -chdir=infra/terraform/envs/dev plan -out=tfplan
#   terraform -chdir=infra/terraform/envs/dev apply tfplan        # only after the plan was reviewed
#   terraform -chdir=infra/terraform/envs/dev destroy             # tear everything down (docs/aws.md)

terraform {
  required_version = "~> 1.17.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75.0"
    }
  }

  # Remote state in the bootstrap bucket. Partial configuration: the bucket name (it contains the account id)
  # comes from backend.hcl (gitignored) or -backend-config in CI. use_lockfile = S3-native locking: a second
  # plan/apply waits on <key>.tflock instead of corrupting the state. (No DynamoDB table needed since 1.10.)
  backend "s3" {
    key          = "envs/dev/terraform.tfstate"
    region       = "us-east-2"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "mlb-statcast-platform", managed-by = "terraform", stack = "dev" }
  }
}

data "aws_caller_identity" "current" {}

locals {
  prefix       = "statcast-${data.aws_caller_identity.current.account_id}"
  state_bucket = "statcast-tfstate-${data.aws_caller_identity.current.account_id}"
  state_key    = "envs/dev/terraform.tfstate"
  budget_name  = "statcast-monthly"
}

# ------------------------------------------------------------------------------------------------ storage

module "bronze" {
  source                 = "../../modules/storage"
  name                   = "${local.prefix}-bronze"
  infrequent_access_days = 90 # raw CSVs are read again only for a reprocess
  force_destroy          = var.force_destroy_buckets
}

module "warehouse" {
  source = "../../modules/storage"
  name   = "${local.prefix}-warehouse"
  # Iceberg tracks its own files and deletes unreferenced ones (snapshot expiry, orphan cleanup); versioning
  # only keeps a safety copy of those deletes, for 30 days.
  noncurrent_version_days = 30
  force_destroy           = var.force_destroy_buckets
}

module "athena_results" {
  source                  = "../../modules/storage"
  name                    = "${local.prefix}-athena-results"
  expire_current_days     = 7 # query results are scratch
  noncurrent_version_days = 1
  force_destroy           = true
}

# ------------------------------------------------------------------------------------------------ catalog

module "catalog" {
  source           = "../../modules/catalog"
  database_name    = var.glue_database
  warehouse_bucket = module.warehouse.name
  results_bucket   = module.athena_results.name
}

# ------------------------------------------------------------------------------------------------ IAM

module "iam" {
  source                = "../../modules/iam"
  bronze_bucket_arn     = module.bronze.arn
  warehouse_bucket_arn  = module.warehouse.arn
  results_bucket_arn    = module.athena_results.arn
  state_bucket_arn      = "arn:aws:s3:::${local.state_bucket}"
  state_key             = local.state_key
  glue_database         = module.catalog.database_name
  athena_workgroup_arn  = module.catalog.workgroup_arn
  budget_name           = local.budget_name
  github_repository     = var.github_repository
  github_subject_prefix = var.github_subject_prefix
}

# ------------------------------------------------------------------------------------------------ budget

# An AWS Budget is a watcher, not a cap: it emails when the month's actual spend passes 80% of $5, and when
# AWS forecasts the month will end above $5. (The first two budgets in an account are free.)
resource "aws_budgets_budget" "monthly" {
  name         = local.budget_name
  budget_type  = "COST"
  limit_amount = var.monthly_budget_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_email]
  }
}
