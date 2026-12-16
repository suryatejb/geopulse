# KEDA: adds and removes Kafka writer pods according to how many pings are waiting in
# Kafka. Terraform installs KEDA itself; the ScaledObject that tells it what to scale is
# a Kubernetes object applied by infra/kubernetes/eks/deploy.ps1 (the eks/autoscaling
# overlay), after the writer exists.
#
# Version: the same 2.21.1 as the kind setup (infra/terraform/phase5). KEDA's
# compatibility table lists v2.21 for Kubernetes 1.34 - 1.36, which includes this
# cluster's 1.36.
#
# Three pods: the operator (reads the Kafka lag and drives the writer's autoscaler), the
# metrics API server (serves that lag to Kubernetes' autoscaler), and the admission
# webhook (checks ScaledObjects when they are created). The control plane must reach the
# last two on the nodes, on ports 6443 and 9443. The EKS module's node security group
# already allows both from the control plane (readiness review item 17; see
# infra/terraform/aws/README.md), so no extra rule is needed. Both are checked in the
# session.

locals {
  keda_namespace     = "keda"
  keda_chart_version = "2.21.1"
}

resource "kubernetes_namespace_v1" "keda" {
  metadata {
    name = local.keda_namespace
  }

  # Created after the cluster; on destroy, removed before the cluster and its add-ons.
  depends_on = [module.eks]
}

resource "helm_release" "keda" {
  name       = "keda"
  repository = "https://kedacore.github.io/charts"
  chart      = "keda"
  version    = local.keda_chart_version
  namespace  = kubernetes_namespace_v1.keda.metadata[0].name

  # Chart defaults otherwise, as on kind (each pod requests 100m CPU and 100 MiB).
  # The addition: Prometheus scrapes KEDA's own metrics (for example the lag value it
  # last read for each ScaledObject), selected by the monitoring release's label.
  values = [
    yamlencode({
      prometheus = {
        operator = {
          enabled = true
          serviceMonitor = {
            enabled          = true
            additionalLabels = { release = local.monitoring_release }
          }
        }
        metricServer = {
          enabled = true
          serviceMonitor = {
            enabled          = true
            additionalLabels = { release = local.monitoring_release }
          }
        }
        webhooks = {
          enabled = true
          serviceMonitor = {
            enabled          = true
            additionalLabels = { release = local.monitoring_release }
          }
        }
      }
    }),
  ]

  wait    = true
  timeout = 600

  # The ServiceMonitors above need the monitoring chart's custom resource definitions,
  # so KEDA is installed after it. On destroy, KEDA is removed first. Run
  # infra/kubernetes/eks/remove.ps1 before that: KEDA must still be running to release
  # the ScaledObject.
  depends_on = [helm_release.monitoring, module.eks]
}
