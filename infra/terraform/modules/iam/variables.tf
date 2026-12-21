variable "bronze_bucket_arn" {
  type = string
}

variable "warehouse_bucket_arn" {
  type = string
}

variable "results_bucket_arn" {
  type = string
}

variable "state_bucket_arn" {
  type = string
}

variable "state_key" {
  description = "Key of the main stack's state object in the state bucket."
  type        = string
}

variable "glue_database" {
  type = string
}

variable "athena_workgroup_arn" {
  type = string
}

variable "budget_name" {
  type = string
}

variable "github_repository" {
  description = "owner/repo allowed to assume the CI plan role through OIDC. Empty: no OIDC provider or CI role."
  type        = string
  default     = ""
}

variable "github_subject_prefix" {
  description = "OIDC subject prefix of the repository: empty for repo:<owner>/<repo>, or the immutable form repo:<owner>@<owner id>/<repo>@<repo id> (gh api repos/<owner>/<repo>/actions/oidc/customization/sub)."
  type        = string
  default     = ""
}

variable "trusted_principal_arns" {
  description = "Who may assume the pipeline and analyst roles. Empty: any IAM principal of this account allowed to."
  type        = list(string)
  default     = []
}
