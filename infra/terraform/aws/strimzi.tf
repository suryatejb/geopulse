# Strimzi: a Kubernetes operator (a program that runs inside the cluster) that creates
# and looks after Kafka. Terraform installs only the operator; the Kafka cluster and its
# topics are Kubernetes objects applied by infra/kubernetes/eks/deploy.ps1.
#
# Version: the same 1.3.1 as the kind setup (infra/kafka). Its release notes say it
# supports Kubernetes 1.32 and newer, and strimzi.io/downloads lists it as tested on
# Kubernetes 1.32 - 1.37, which includes this cluster's 1.36.

locals {
  strimzi_chart_version = "1.3.1"
  kafka_namespace       = "kafka"
}

resource "kubernetes_namespace_v1" "kafka" {
  metadata {
    name = local.kafka_namespace
  }

  # Created after the cluster; on destroy, removed before the cluster and its add-ons.
  # Run infra/kubernetes/eks/remove.ps1 first: it deletes the Kafka topics while the
  # operator can still remove their finalizers, and the broker volumes.
  depends_on = [module.eks]
}

resource "helm_release" "strimzi" {
  name       = "strimzi"
  repository = "https://strimzi.io/charts/"
  chart      = "strimzi-kafka-operator"
  version    = local.strimzi_chart_version
  namespace  = kubernetes_namespace_v1.kafka.metadata[0].name

  values = [
    # The kind settings (watch only the kafka namespace) ...
    file("${path.module}/../../kafka/strimzi-values.yaml"),
    # ... with more room than on the laptop. On kind the operator restarted twice after
    # timeouts renewing its leadership lease while the host was short of memory.
    yamlencode({
      resources = {
        requests = {
          cpu    = "200m"
          memory = "384Mi"
        }
        limits = {
          memory = "512Mi"
        }
      }
    }),
  ]

  wait    = true
  timeout = 600

  # The node group must exist for the operator pod to start. On destroy, the operator is
  # removed before the namespace and the cluster.
  depends_on = [module.eks]
}
