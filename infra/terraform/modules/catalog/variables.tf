variable "database_name" {
  description = "Glue database (the Iceberg namespace). Lowercase letters, digits and underscores for Athena."
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9_]+$", var.database_name))
    error_message = "Athena needs lowercase letters, digits and underscores only."
  }
}

variable "warehouse_bucket" {
  description = "Bucket holding the Iceberg tables' data and metadata."
  type        = string
}

variable "results_bucket" {
  description = "Bucket Athena writes query results to."
  type        = string
}

variable "workgroup_name" {
  type    = string
  default = "statcast"
}

variable "bytes_scanned_cutoff_per_query" {
  description = "Athena cancels a query that scans more than this (1 GB = $0.005)."
  type        = number
  default     = 1073741824
}
