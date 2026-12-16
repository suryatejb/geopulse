# ---------------------------------------------------------------------------
# Data bucket (created once, kept between sessions)
# ---------------------------------------------------------------------------
#
# Holds data the cluster writes to S3:
#   checkpoints/   Spark streaming checkpoints (Stage 5). Each session writes under its
#                  own prefix (checkpoints/live-stats/<session>/, chosen by the main
#                  stack); infra/kubernetes/eks/remove.ps1 deletes it, and the lifecycle
#                  rule below deletes anything left after 3 days.
#   lake/          The data lake (Stage 6): Iceberg table files. Each session writes
#                  under its own prefix (lake/session-<id>/, chosen by the main stack;
#                  the tables are listed in a Glue database the main stack creates and
#                  destroys). remove.ps1 deletes the prefix; the lifecycle rule below
#                  deletes anything left under lake/session-* after 3 days. Other
#                  paths under lake/ are not expired, so a lake kept between sessions
#                  could live there later.
#
# It lives here, not in the main stack, because the main stack is destroyed after every
# session: a bucket there would be recreated each time and could not keep lake data. Only
# the pods of one session get access to it, through EKS Pod Identity, for exactly that
# session's prefix (see infra/terraform/aws/spark.tf).
#
# Name: <data_bucket_prefix>-<account ID>. Bucket names are global across all AWS
# accounts; the account ID makes it unique, as for the state bucket. The main stack
# builds the same name from the same two parts, so the name is never written in a file.

locals {
  data_bucket_name = "${var.data_bucket_prefix}-${data.aws_caller_identity.current.account_id}"
}

resource "aws_s3_bucket" "data" {
  bucket = local.data_bucket_name

  # No force_destroy: Terraform refuses to delete the bucket while it holds objects.
}

resource "aws_s3_bucket_ownership_controls" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_public_access_block" "data" {
  bucket = aws_s3_bucket.data.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  rule {
    apply_server_side_encryption_by_default {
      # SSE-S3: encrypted at rest with no KMS key charges.
      sse_algorithm = "AES256"
    }
  }
}

# No versioning: a streaming checkpoint rewrites small files every few seconds, and
# keeping every old version would only add cost.

resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id

  # Safety net: remove.ps1 deletes each session's checkpoint, but if a session ends
  # without it (for example a failed deploy), S3 deletes the files after 3 days.
  rule {
    id     = "expire-checkpoints"
    status = "Enabled"

    filter {
      prefix = "checkpoints/"
    }

    expiration {
      days = 3
    }
  }

  # The same safety net for each session's lake tables (Stage 6).
  rule {
    id     = "expire-lake-sessions"
    status = "Enabled"

    filter {
      prefix = "lake/session-"
    }

    expiration {
      days = 3
    }
  }

  # Unfinished multipart uploads are invisible in listings but are still billed.
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

data "aws_iam_policy_document" "data" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.data.arn,
      "${aws_s3_bucket.data.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "data" {
  bucket = aws_s3_bucket.data.id
  policy = data.aws_iam_policy_document.data.json

  depends_on = [aws_s3_bucket_public_access_block.data]
}
