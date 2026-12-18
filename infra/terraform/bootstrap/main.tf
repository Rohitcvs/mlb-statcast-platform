# Bootstrap: the S3 bucket that holds the main stack's Terraform state.
#
# Chicken and egg: remote state needs a bucket, and the bucket should be managed by Terraform too. So this small
# root module keeps its OWN state locally (terraform.tfstate in this folder, gitignored) and creates only the state
# bucket. Everything else (envs/dev) stores its state in that bucket.
#
#   terraform -chdir=infra/terraform/bootstrap init
#   terraform -chdir=infra/terraform/bootstrap plan -out=tfplan
#   terraform -chdir=infra/terraform/bootstrap apply tfplan

terraform {
  required_version = "~> 1.17.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75.0"
    }
  }
}

provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "mlb-statcast-platform", managed-by = "terraform", stack = "bootstrap" }
  }
}

variable "region" {
  description = "AWS region for the state bucket (and the whole project)."
  type        = string
  default     = "us-east-2"
}

data "aws_caller_identity" "current" {}

locals {
  # Bucket names are global across all AWS accounts; the account id makes this one unique without a random suffix.
  state_bucket = "statcast-tfstate-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket" "state" {
  bucket = local.state_bucket
  # Destroying the bootstrap must be deliberate: empty the bucket first (docs/aws.md, "Tear down").
  force_destroy = false
}

# Versioning: every state write keeps the previous version, so a bad apply's state can be rolled back.
resource "aws_s3_bucket_versioning" "state" {
  bucket = aws_s3_bucket.state.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256" # SSE-S3: free, AWS-managed keys (KMS keys cost $1/month each)
    }
  }
}

resource "aws_s3_bucket_public_access_block" "state" {
  bucket                  = aws_s3_bucket.state.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    object_ownership = "BucketOwnerEnforced" # ACLs off: access is decided by IAM policies only
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "state" {
  bucket = aws_s3_bucket.state.id
  rule {
    id     = "expire-old-state-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days           = 90
      newer_noncurrent_versions = 10 # always keep the last 10 versions, however old
    }
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

# Refuse plain-HTTP requests to the state (it can contain resource attributes worth protecting).
resource "aws_s3_bucket_policy" "state" {
  bucket = aws_s3_bucket.state.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.state.arn, "${aws_s3_bucket.state.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
  depends_on = [aws_s3_bucket_public_access_block.state]
}

output "state_bucket" {
  description = "Put this in envs/dev/backend.hcl as `bucket`."
  value       = aws_s3_bucket.state.bucket
}
