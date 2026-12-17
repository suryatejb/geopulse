# Where the tables live, and the Glue database and Athena workgroup that use them.
#
# Persistence: none between sessions. The data generator is deterministic (fixed seed),
# so every session makes exactly the same rows again, and nothing has to be kept.
# Every session writes under its own prefix in the data bucket (created by the
# bootstrap stack):
#
#   lake/session-scale-<id>/                    Iceberg table files
#   lake/session-scale-<id>/athena-results/     Athena query results
#   lake/session-scale-<id>/code/               the code archive the machine builds from
#   lake/session-scale-<id>/logs/               the full log of each run
#   lake/session-scale-<id>/status/             status.json and the machine's own logs,
#                                               updated every two minutes
#
# infra/lakehouse/session.ps1 deletes the prefix at teardown, and the bootstrap stack's
# existing lifecycle rule ("lake/session-", 3 days) deletes anything left behind; no
# change to the bootstrap stack is needed.

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

resource "random_id" "session" {
  byte_length = 4
}

locals {
  data_bucket_name = "${var.data_bucket_prefix}-${data.aws_caller_identity.current.account_id}"
  data_bucket_arn  = "arn:${data.aws_partition.current.partition}:s3:::${local.data_bucket_name}"

  session_prefix = "lake/session-scale-${random_id.session.hex}"
  warehouse      = "s3://${local.data_bucket_name}/${local.session_prefix}"

  glue_arn_prefix   = "arn:${data.aws_partition.current.partition}:glue:${var.region}:${data.aws_caller_identity.current.account_id}"
  glue_catalog_arn  = "${local.glue_arn_prefix}:catalog"
  glue_database_arn = "${local.glue_arn_prefix}:database/${var.lake_database}"
  glue_tables_arn   = "${local.glue_arn_prefix}:table/${var.lake_database}/*"
}

resource "aws_glue_catalog_database" "lake" {
  name         = var.lake_database
  description  = "GeoPulse lakehouse experiments (upgrade 1); destroyed at the end of each session."
  location_uri = "${local.warehouse}/${var.lake_database}.db"

  # Destroying the database also deletes its table entries (not their files on S3;
  # session.ps1 deletes those).
}

# Athena workgroup: its settings override whatever a query asks for
# (enforce_workgroup_configuration), so every query
# - writes its results under this session's prefix (deleted at teardown);
# - is cancelled if it would scan more than athena_scan_limit_gb (see variables.tf).
resource "aws_athena_workgroup" "lake" {
  name        = local.name
  description = "GeoPulse lakehouse experiments: per-query scan limit, results under the session prefix."

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    bytes_scanned_cutoff_per_query     = var.athena_scan_limit_gb * 1024 * 1024 * 1024

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "${local.warehouse}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }

  # Deletes the workgroup even though it has a query history.
  force_destroy = true
}

# The code the machine runs (see var.code_archive). Uploaded by Terraform, so it is in
# place before the machine starts; source_hash makes a new archive a planned change.
resource "aws_s3_object" "code" {
  bucket       = local.data_bucket_name
  key          = "${local.session_prefix}/code/geopulse.tar.gz"
  source       = var.code_archive
  source_hash  = local.code_sha256
  content_type = "application/gzip"
}
