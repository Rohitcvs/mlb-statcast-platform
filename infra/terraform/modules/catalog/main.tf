# The Iceberg catalog on AWS and the engine that queries it.
#
# Glue Data Catalog: a managed metastore. For an Iceberg table it stores only a pointer, metadata_location, to the
# table's current metadata.json in S3. A commit is "swap that pointer if it still points where I started"
# (Glue's optimistic locking via VersionId), which is the same atomic swap the local REST catalog performs.
# The table itself is created by the pipeline (PyIceberg), not by Terraform: its schema, partitioning and
# snapshots are data the pipeline owns, and Terraform would otherwise fight every commit.
#
# Athena: serverless SQL, billed per byte scanned ($5 per TB, 10 MB minimum per query). The workgroup puts every
# query's results in the results bucket and stops any query that would scan more than the cutoff.

terraform {
  required_providers {
    aws = {
      source = "hashicorp/aws"
    }
  }
}

resource "aws_glue_catalog_database" "this" {
  name         = var.database_name
  description  = "Iceberg tables of the MLB Statcast platform (Silver pitches)."
  location_uri = "s3://${var.warehouse_bucket}/${var.database_name}.db"
}

resource "aws_athena_workgroup" "this" {
  name          = var.workgroup_name
  force_destroy = true # its saved query history only; results live in the results bucket

  configuration {
    enforce_workgroup_configuration    = true # clients can't redirect results or lift the cutoff
    publish_cloudwatch_metrics_enabled = false
    bytes_scanned_cutoff_per_query     = var.bytes_scanned_cutoff_per_query
    engine_version {
      selected_engine_version = "Athena engine version 3"
    }
    result_configuration {
      output_location = "s3://${var.results_bucket}/athena/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
