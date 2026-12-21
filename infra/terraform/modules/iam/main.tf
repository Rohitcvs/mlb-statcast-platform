# Who may do what. Three roles, each with only the permissions its job needs (least privilege):
#
#   statcast-pipeline   writes Bronze and the Iceberg warehouse, and commits to the one Glue database.
#                       Can't read or write any other bucket, can't delete Bronze, can't drop the table.
#   statcast-analyst    runs Athena queries in the one workgroup and reads the warehouse and catalog.
#                       Writes only Athena's result files. Can't change data, tables or the catalog.
#   statcast-ci-plan    assumed by GitHub Actions through OIDC, for `terraform plan` on pull requests. Reads the
#                       project's resource settings and the state, writes only the state lock file.
#
# A role has two policies:
#   - The trust policy (assume_role_policy) says WHO may assume it.
#   - The permissions policy says WHAT it may then do.
# Anything not allowed is denied by default.

terraform {
  required_providers {
    aws = {
      source = "hashicorp/aws"
    }
  }
}

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_partition" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
  region  = data.aws_region.current.region
  arn     = data.aws_partition.current.partition

  glue_catalog  = "arn:${local.arn}:glue:${local.region}:${local.account}:catalog"
  glue_database = "arn:${local.arn}:glue:${local.region}:${local.account}:database/${var.glue_database}"
  glue_tables   = "arn:${local.arn}:glue:${local.region}:${local.account}:table/${var.glue_database}/*"

  # Pipeline and analyst roles are assumed by people/processes in THIS account that IAM already allows to call
  # sts:AssumeRole on them (your admin or SSO user). The account root principal means "delegate to IAM in this
  # account", not "the root user".
  github_subject_prefix = var.github_subject_prefix != "" ? var.github_subject_prefix : "repo:${var.github_repository}"

  trusted = length(var.trusted_principal_arns) > 0 ? var.trusted_principal_arns : ["arn:${local.arn}:iam::${local.account}:root"]
}

data "aws_iam_policy_document" "assume_from_account" {
  statement {
    actions = ["sts:AssumeRole", "sts:TagSession"]
    principals {
      type        = "AWS"
      identifiers = local.trusted
    }
  }
}

# ------------------------------------------------------------------------------------------------ pipeline

resource "aws_iam_role" "pipeline" {
  name                 = "statcast-pipeline"
  description          = "Writes Bronze and the Iceberg warehouse, commits to the statcast Glue database."
  assume_role_policy   = data.aws_iam_policy_document.assume_from_account.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "pipeline" {
  statement {
    sid       = "ListOwnBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.bronze_bucket_arn, var.warehouse_bucket_arn]
  }
  statement {
    sid       = "ReadWriteBronze"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${var.bronze_bucket_arn}/*"]
  }
  statement {
    # Delete only in the warehouse: Iceberg's snapshot expiry and orphan cleanup remove unreferenced files.
    sid       = "ReadWriteDeleteWarehouse"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
    resources = ["${var.warehouse_bucket_arn}/*"]
  }
  statement {
    # Create and commit (UpdateTable swaps metadata_location) tables in the one database. No DeleteTable, no
    # CreateDatabase: the database is Terraform's, and dropping a table is an admin decision.
    sid = "IcebergCommitsInOwnDatabase"
    actions = [
      "glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable",
    ]
    resources = [local.glue_catalog, local.glue_database, local.glue_tables]
  }
}

resource "aws_iam_role_policy" "pipeline" {
  name   = "pipeline-least-privilege"
  role   = aws_iam_role.pipeline.id
  policy = data.aws_iam_policy_document.pipeline.json
}

# ------------------------------------------------------------------------------------------------ analyst

resource "aws_iam_role" "analyst" {
  name                 = "statcast-analyst"
  description          = "Read-only: Athena queries over the Iceberg tables."
  assume_role_policy   = data.aws_iam_policy_document.assume_from_account.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "analyst" {
  statement {
    sid = "QueryInOwnWorkgroup"
    actions = [
      "athena:StartQueryExecution", "athena:StopQueryExecution", "athena:GetQueryExecution",
      "athena:GetQueryResults", "athena:GetQueryRuntimeStatistics", "athena:BatchGetQueryExecution",
      "athena:ListQueryExecutions", "athena:GetWorkGroup",
    ]
    resources = [var.athena_workgroup_arn]
  }
  statement {
    sid       = "ListForTheConsole"
    actions   = ["athena:ListWorkGroups", "athena:ListDataCatalogs", "athena:GetDataCatalog"]
    resources = ["*"]
  }
  statement {
    sid = "ReadCatalog"
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:GetPartition", "glue:GetPartitions",
    ]
    resources = [local.glue_catalog, local.glue_database, local.glue_tables]
  }
  statement {
    # Athena reads table files with the caller's own permissions.
    sid       = "ReadWarehouse"
    actions   = ["s3:GetObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.warehouse_bucket_arn, "${var.warehouse_bucket_arn}/*"]
  }
  statement {
    # The one write it needs: Athena stores each query's result as a CSV under athena/ in the results bucket.
    sid       = "AthenaResultsOnly"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"]
    resources = ["${var.results_bucket_arn}/athena/*"]
  }
  statement {
    sid       = "ListResults"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [var.results_bucket_arn]
  }
}

resource "aws_iam_role_policy" "analyst" {
  name   = "analyst-read-only"
  role   = aws_iam_role.analyst.id
  policy = data.aws_iam_policy_document.analyst.json
}

# ------------------------------------------------------------------------------------------------ GitHub OIDC

# OIDC: GitHub Actions issues each job a short-lived signed token (a JWT) naming the repository and event. AWS
# verifies the signature against GitHub's published keys and, if the trust policy's conditions match, hands
# back temporary credentials (1 hour). No AWS access key is ever stored in GitHub.
resource "aws_iam_openid_connect_provider" "github" {
  count          = var.github_repository == "" ? 0 : 1
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_policy_document" "assume_from_github_prs" {
  count = var.github_repository == "" ? 0 : 1
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github[0].arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    # Only pull-request jobs of this one repository: no other repo, branch push or fork's workflow on another
    # repo can assume it. The subject prefix is "repo:owner/repo", or with GitHub's immutable subjects
    # "repo:owner@<owner id>/repo@<repo id>", which a renamed or re-created repository can't reuse.
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["${local.github_subject_prefix}:pull_request"]
    }
  }
}

resource "aws_iam_role" "ci_plan" {
  count                = var.github_repository == "" ? 0 : 1
  name                 = "statcast-ci-plan"
  description          = "terraform plan from GitHub Actions pull requests (read-only + state lock)."
  assume_role_policy   = data.aws_iam_policy_document.assume_from_github_prs[0].json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "ci_plan" {
  statement {
    # Bucket-level settings only (encryption, versioning, lifecycle, policy...), not the objects in them.
    sid       = "ReadBucketSettings"
    actions   = ["s3:Get*", "s3:ListBucket"]
    resources = [var.bronze_bucket_arn, var.warehouse_bucket_arn, var.results_bucket_arn, var.state_bucket_arn]
  }
  statement {
    sid       = "ReadState"
    actions   = ["s3:GetObject"]
    resources = ["${var.state_bucket_arn}/${var.state_key}"]
  }
  statement {
    # S3-native state locking: plan creates <key>.tflock while it runs and deletes it afterwards.
    sid       = "StateLockFile"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${var.state_bucket_arn}/${var.state_key}.tflock"]
  }
  statement {
    sid       = "ReadCatalogAndWorkgroup"
    actions   = ["glue:GetDatabase", "glue:GetTags", "athena:GetWorkGroup", "athena:ListTagsForResource"]
    resources = [local.glue_catalog, local.glue_database, var.athena_workgroup_arn]
  }
  statement {
    sid = "ReadProjectIam"
    actions = [
      "iam:GetRole", "iam:GetRolePolicy", "iam:ListRolePolicies", "iam:ListAttachedRolePolicies",
      "iam:ListRoleTags", "iam:GetOpenIDConnectProvider",
    ]
    resources = [
      "arn:${local.arn}:iam::${local.account}:role/statcast-*",
      "arn:${local.arn}:iam::${local.account}:oidc-provider/token.actions.githubusercontent.com",
    ]
  }
  statement {
    sid       = "ReadBudget"
    actions   = ["budgets:ViewBudget", "budgets:ListTagsForResource"]
    resources = ["arn:${local.arn}:budgets::${local.account}:budget/${var.budget_name}"]
  }
}

resource "aws_iam_role_policy" "ci_plan" {
  count  = var.github_repository == "" ? 0 : 1
  name   = "plan-read-only"
  role   = aws_iam_role.ci_plan[0].id
  policy = data.aws_iam_policy_document.ci_plan.json
}
