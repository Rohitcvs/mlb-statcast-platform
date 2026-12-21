variable "region" {
  type    = string
  default = "us-east-2"
}

variable "glue_database" {
  description = "Glue database = Iceberg namespace; the pipeline writes <glue_database>.pitches."
  type        = string
  default     = "statcast_silver"
}

variable "budget_email" {
  description = "Where the budget alerts go. Set it in terraform.tfvars (gitignored) or TF_VAR_budget_email."
  type        = string
  sensitive   = true
  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_email))
    error_message = "budget_email must be an email address."
  }
}

variable "monthly_budget_usd" {
  type    = string
  default = "5"
}

variable "github_repository" {
  description = "owner/repo whose pull requests may run terraform plan through OIDC. Empty: no CI role."
  type        = string
  default     = ""
}

variable "github_subject_prefix" {
  description = "Set when the repository uses GitHub's immutable OIDC subjects: repo:<owner>@<owner id>/<repo>@<repo id>."
  type        = string
  default     = ""
}

variable "force_destroy_buckets" {
  description = "Let destroy delete the Bronze and warehouse buckets with their objects. Off: destroy stops at non-empty buckets."
  type        = bool
  default     = false
}
