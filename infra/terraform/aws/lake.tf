# The data lake (Stage 6): Apache Iceberg tables whose files are under this session's
# lake/ prefix in the data bucket, listed in an AWS Glue database (the Glue Data
# Catalog replaces the file-based "Hadoop" catalog used on kind: readiness review
# MUST-FIX 5).
#
# The lake is reset every session, like Kafka and the Spark checkpoints:
# - the Glue database is created here and destroyed with the cluster;
# - the table files go under lake/session-<id>/ (the same random session ID as the
#   Spark checkpoint), which infra/kubernetes/eks/remove.ps1 deletes; a lifecycle rule
#   in the bootstrap stack deletes anything left after 3 days.
# Why not keep it between sessions: the archived rows carry Kafka offsets and vehicle
# IDs that start again in every session, so rows from two sessions would collide, and
# each session's tests compare the lake with that session's Citus data.
#
# Who can use it: only pods with the geopulse-lake service account (the archiver,
# backfill, batch and maintenance jobs, and the lake-query/check pod). Its Pod Identity
# role can read and write this session's lake/ prefix and the archiver's checkpoint
# prefix, and use this one Glue database; nothing else (MUST-FIX 6: no access keys).

locals {
  lake_service_account = "geopulse-lake"

  lake_prefix                = "lake/session-${random_id.spark_session.hex}"
  lake_warehouse             = "s3://${local.data_bucket_name}/${local.lake_prefix}"
  archiver_checkpoint_prefix = "checkpoints/archiver/session-${random_id.spark_session.hex}"

  glue_arn_prefix   = "arn:${data.aws_partition.current.partition}:glue:${var.region}:${data.aws_caller_identity.current.account_id}"
  glue_catalog_arn  = "${local.glue_arn_prefix}:catalog"
  glue_database_arn = "${local.glue_arn_prefix}:database/${var.lake_database}"
  glue_tables_arn   = "${local.glue_arn_prefix}:table/${var.lake_database}/*"
}

resource "aws_glue_catalog_database" "lake" {
  name        = var.lake_database
  description = "GeoPulse data lake: Iceberg tables for this session (destroyed with the cluster)."

  # Iceberg puts each table under <location>/<table name>.
  location_uri = "${local.lake_warehouse}/${var.lake_database}.db"

  tags = local.tags

  # Destroying the database also deletes the table entries the jobs created in it
  # (not their files on S3; remove.ps1 deletes those).
}

# ---------------------------------------------------------------------------
# Service account for the lake jobs, allowed to start Spark executors
# ---------------------------------------------------------------------------

resource "kubernetes_service_account_v1" "lake" {
  metadata {
    name      = local.lake_service_account
    namespace = kubernetes_namespace_v1.geopulse.metadata[0].name
  }
}

# The Spark Operator chart's Role for Spark drivers (create executor pods, their
# services and config maps), bound to this account too.
resource "kubernetes_role_binding_v1" "lake_spark" {
  metadata {
    name      = local.lake_service_account
    namespace = kubernetes_namespace_v1.geopulse.metadata[0].name
  }

  role_ref {
    api_group = "rbac.authorization.k8s.io"
    kind      = "Role"
    name      = local.spark_service_account
  }

  subject {
    kind      = "ServiceAccount"
    name      = kubernetes_service_account_v1.lake.metadata[0].name
    namespace = kubernetes_namespace_v1.geopulse.metadata[0].name
  }

  depends_on = [helm_release.spark_operator]
}

# ---------------------------------------------------------------------------
# Lake permissions (EKS Pod Identity; no access keys)
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "lake" {
  # List only inside this session's two prefixes.
  statement {
    sid       = "ListSessionPrefixes"
    actions   = ["s3:ListBucket"]
    resources = [local.data_bucket_arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = [
        local.lake_prefix,
        "${local.lake_prefix}/*",
        local.archiver_checkpoint_prefix,
        "${local.archiver_checkpoint_prefix}/*",
      ]
    }
  }

  # Read, write and delete only inside them (Iceberg deletes files when snapshots
  # expire; Spark deletes old checkpoint files).
  statement {
    sid = "ReadWriteSessionPrefixes"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      "${local.data_bucket_arn}/${local.lake_prefix}/*",
      "${local.data_bucket_arn}/${local.archiver_checkpoint_prefix}",
      "${local.data_bucket_arn}/${local.archiver_checkpoint_prefix}/*",
    ]
  }

  # The Glue database: read it, and create, read, update and drop tables in it.
  # Not allowed: creating or deleting databases, or touching any other database.
  # (Glue checks the catalog, the database and the table for table actions, so all
  # three are listed.)
  statement {
    sid = "GlueSessionDatabase"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
    ]
    resources = [
      local.glue_catalog_arn,
      local.glue_database_arn,
      local.glue_tables_arn,
    ]
  }
}

module "lake_pod_identity" {
  source  = "terraform-aws-modules/eks-pod-identity/aws"
  version = "~> 2.12"

  name = "${var.cluster_name}-lake"

  attach_custom_policy    = true
  source_policy_documents = [data.aws_iam_policy_document.lake.json]

  associations = {
    lake = {
      cluster_name    = module.eks.cluster_name
      namespace       = local.app_namespace
      service_account = local.lake_service_account
    }
  }

  tags = local.tags
}
