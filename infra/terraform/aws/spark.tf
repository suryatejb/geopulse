# Spark: the Spark Operator, and the S3 access the live-statistics job needs for its
# checkpoint. Terraform installs the operator; the SparkApplication (the job itself) is a
# Kubernetes object applied by infra/kubernetes/eks/deploy.ps1 (the eks/spark overlay),
# after Kafka, Redis and these permissions exist.
#
# Version: the same Spark Operator 2.6.0 as the kind setup. It is tested on Kubernetes
# 1.32-1.35 and used here one version beyond, on 1.36 (within the usual client/server
# version skew; nothing in its release notes excludes it).
#
# Two pods: the controller (turns a SparkApplication into a driver pod by running
# spark-submit) and the admission webhook (adds the volumes, environment and service
# account from the SparkApplication to the driver and executor pods). The control plane
# reaches the webhook on the nodes on port 9443, which the EKS module's node security
# group already allows (as for KEDA: readiness review item 17).

locals {
  spark_operator_namespace     = "spark-operator"
  spark_operator_chart_version = "2.6.0"

  # Service account for the Spark driver AND its executors. The operator chart creates
  # it (with the permissions the driver needs to start executors) in the geopulse
  # namespace. Pod Identity gives it the checkpoint permissions below.
  spark_service_account = "geopulse-spark"

  # The data bucket is created by the bootstrap stack from the same two parts, so the
  # name is never written in a file (it contains the account ID).
  data_bucket_name = "${var.data_bucket_prefix}-${data.aws_caller_identity.current.account_id}"
  data_bucket_arn  = "arn:${data.aws_partition.current.partition}:s3:::${local.data_bucket_name}"

  # A fresh checkpoint for every session. Kafka is new in every session, so offsets
  # stored by an earlier session would point at messages that no longer exist. The
  # session ID is random and created with the cluster, so each apply gets a new, empty
  # prefix; the job's permissions cover only this prefix.
  spark_checkpoint_prefix = "checkpoints/live-stats/session-${random_id.spark_session.hex}"
}

data "aws_caller_identity" "current" {}

data "aws_partition" "current" {}

resource "random_id" "spark_session" {
  byte_length = 4
}

# ---------------------------------------------------------------------------
# Spark Operator
# ---------------------------------------------------------------------------

resource "kubernetes_namespace_v1" "spark_operator" {
  metadata {
    name = local.spark_operator_namespace
  }

  # Created after the cluster; on destroy, removed before the cluster and its add-ons.
  depends_on = [module.eks]
}

resource "helm_release" "spark_operator" {
  name       = "geopulse-spark-operator"
  repository = "https://kubeflow.github.io/spark-operator"
  chart      = "spark-operator"
  version    = local.spark_operator_chart_version
  namespace  = kubernetes_namespace_v1.spark_operator.metadata[0].name

  # The kind values (one controller worker, small requests, jobs only in the geopulse
  # namespace, no metrics), plus a fixed name for the Spark service account so the Pod
  # Identity association below can point at it.
  values = [
    file("${path.module}/../../kubernetes/phase3/spark-operator-values.yaml"),
    yamlencode({
      spark = {
        serviceAccount = {
          create = true
          name   = local.spark_service_account
        }
      }
    }),
  ]

  wait    = true
  timeout = 600

  # The chart creates the Spark service account and its permissions in the geopulse
  # namespace, so that namespace must exist. On destroy, the operator is removed first.
  # Run infra/kubernetes/eks/remove.ps1 before that: the operator must still be running
  # to delete the SparkApplication and its pods.
  depends_on = [module.eks, kubernetes_namespace_v1.geopulse]
}

# ---------------------------------------------------------------------------
# Checkpoint permissions (EKS Pod Identity; no access keys)
# ---------------------------------------------------------------------------

data "aws_iam_policy_document" "spark_checkpoints" {
  # List only inside this session's prefix.
  statement {
    sid       = "ListSessionCheckpoint"
    actions   = ["s3:ListBucket"]
    resources = [local.data_bucket_arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values = [
        local.spark_checkpoint_prefix,
        "${local.spark_checkpoint_prefix}/*",
      ]
    }
  }

  # Read, write and delete only this session's checkpoint files.
  statement {
    sid = "ReadWriteSessionCheckpoint"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
    ]
    resources = [
      "${local.data_bucket_arn}/${local.spark_checkpoint_prefix}",
      "${local.data_bucket_arn}/${local.spark_checkpoint_prefix}/*",
    ]
  }

  # Nothing above the prefix. Tested offline (S3 emulator with the same statements): the
  # job writes, restarts and resumes its checkpoint without reading any parent folder.
}

module "spark_pod_identity" {
  source  = "terraform-aws-modules/eks-pod-identity/aws"
  version = "~> 2.12"

  name = "${var.cluster_name}-spark-checkpoints"

  attach_custom_policy    = true
  source_policy_documents = [data.aws_iam_policy_document.spark_checkpoints.json]

  # The association can exist before the service account: pods that use the account
  # get credentials from the moment they start.
  associations = {
    spark = {
      cluster_name    = module.eks.cluster_name
      namespace       = local.app_namespace
      service_account = local.spark_service_account
    }
  }

  tags = local.tags
}
