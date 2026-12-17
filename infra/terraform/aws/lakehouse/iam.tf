# The machine's role: what the code on it may do, with no access keys anywhere (the
# machine gets short-lived credentials from its instance profile).
#
# Allowed:
# - SSM: the agent may register and receive commands (AWS managed policy
#   AmazonSSMManagedInstanceCore; no SSH key exists);
# - S3: list, read, write and delete only under this session's prefix;
# - Glue: tables in this one database, nothing else (no creating or deleting databases);
# - Athena: run queries in this one workgroup.

data "aws_iam_policy_document" "assume_ec2" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "machine" {
  name               = local.name
  assume_role_policy = data.aws_iam_policy_document.assume_ec2.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.machine.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

data "aws_iam_policy_document" "machine" {
  statement {
    sid       = "ListSessionPrefix"
    actions   = ["s3:ListBucket"]
    resources = [local.data_bucket_arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = [local.session_prefix, "${local.session_prefix}/*"]
    }
  }

  # Athena checks where the results bucket is before it writes to it.
  statement {
    sid       = "BucketLocation"
    actions   = ["s3:GetBucketLocation"]
    resources = [local.data_bucket_arn]
  }

  statement {
    sid = "ReadWriteSessionPrefix"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${local.data_bucket_arn}/${local.session_prefix}/*"]
  }

  # Spark (Iceberg's Glue catalog) creates, changes and drops tables; Athena reads them.
  # Glue checks the catalog, the database and the table, so all three are listed.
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
    resources = [local.glue_catalog_arn, local.glue_database_arn, local.glue_tables_arn]
  }

  statement {
    sid = "AthenaWorkgroup"
    actions = [
      "athena:StartQueryExecution",
      "athena:GetQueryExecution",
      "athena:GetQueryResults",
      "athena:StopQueryExecution",
      "athena:GetWorkGroup",
    ]
    resources = [aws_athena_workgroup.lake.arn]
  }
}

resource "aws_iam_role_policy" "machine" {
  name   = "${local.name}-session"
  role   = aws_iam_role.machine.id
  policy = data.aws_iam_policy_document.machine.json
}

resource "aws_iam_instance_profile" "machine" {
  name = local.name
  role = aws_iam_role.machine.name
}
