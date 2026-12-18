variable "name" {
  description = "Globally unique bucket name."
  type        = string
}

variable "noncurrent_version_days" {
  description = "Days an overwritten or deleted object's old version is kept before it expires."
  type        = number
  default     = 30
}

variable "expire_current_days" {
  description = "Delete current objects after this many days (null: keep them). For scratch data such as query results."
  type        = number
  default     = null
}

variable "infrequent_access_days" {
  description = "Move current objects to S3 Standard-IA after this many days (null: stay in Standard). Min 30."
  type        = number
  default     = null
  validation {
    condition     = var.infrequent_access_days == null || try(var.infrequent_access_days >= 30, false)
    error_message = "S3 only transitions to STANDARD_IA after at least 30 days."
  }
}

variable "force_destroy" {
  description = "Let `terraform destroy` delete the bucket even when it still holds objects (and versions)."
  type        = bool
  default     = false
}
