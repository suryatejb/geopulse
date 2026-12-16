# Monitoring: kube-prometheus-stack (Prometheus, Alertmanager, Grafana, the Prometheus
# Operator, kube-state-metrics and node-exporter). Terraform installs the chart; the
# GeoPulse scrape targets, alert rules and dashboard are Kubernetes objects applied by
# infra/kubernetes/eks/deploy.ps1 (the eks/monitoring overlay).
#
# Version: the same chart as the kind setup, 93.3.0 (Prometheus Operator v0.95.2). The
# chart requires Kubernetes 1.25 or newer, which includes this cluster's 1.36.
#
# Settings: the kind values (infra/monitoring/values.yaml: Alertmanager sends alerts to the
# API's /internal/alerts, Grafana reads its admin password from a Secret) plus the EKS
# changes below.

locals {
  monitoring_namespace     = "monitoring"
  monitoring_release       = "geopulse-monitoring"
  monitoring_chart_version = "93.3.0"
}

resource "kubernetes_namespace_v1" "monitoring" {
  metadata {
    name = local.monitoring_namespace
  }

  # Created after the cluster; on destroy, removed before the cluster and its add-ons.
  depends_on = [module.eks]
}

# Grafana admin password: generated for each session and stored only in this Secret and
# in Terraform state (the encrypted, private S3 bucket). Nothing prints it: the
# dashboard captures use anonymous read-only access (see grafana.ini below).
resource "random_password" "grafana_admin" {
  length  = 32
  special = false
}

# Same name and keys as the secret the kind scripts create (infra/monitoring/toggle.ps1).
resource "kubernetes_secret_v1" "grafana_admin" {
  metadata {
    name      = "geopulse-grafana-admin"
    namespace = kubernetes_namespace_v1.monitoring.metadata[0].name
  }

  type = "Opaque"

  data = {
    "admin-user"     = "admin"
    "admin-password" = random_password.grafana_admin.result
  }
}

resource "helm_release" "monitoring" {
  # The release name is part of the contract: the ServiceMonitors, PodMonitors and rules
  # in infra/monitoring carry the label release: geopulse-monitoring, which is what this
  # Prometheus selects.
  name       = local.monitoring_release
  repository = "https://prometheus-community.github.io/helm-charts"
  chart      = "kube-prometheus-stack"
  version    = local.monitoring_chart_version
  namespace  = kubernetes_namespace_v1.monitoring.metadata[0].name

  values = [
    file("${path.module}/../../monitoring/values.yaml"),
    yamlencode({
      prometheus = {
        prometheusSpec = {
          # Readiness review item 12: kind gave Prometheus a 768 MiB limit. Here it
          # scrapes 3 brokers, Kafka Exporter, KEDA, the API, and node-exporter and
          # the kubelet on every node, so it gets 2 GiB, requested in full so the
          # scheduler reserves it.
          resources = {
            requests = {
              cpu    = "250m"
              memory = "2Gi"
            }
            limits = {
              memory = "2Gi"
            }
          }
          # No persistent disk: with no storageSpec the operator uses an emptyDir
          # (space on the node's own disk), deleted with the pod. A session lasts about
          # two hours and the data is not needed afterwards, so there is no EBS volume
          # to pay for or to leave behind. 6 hours covers a whole session; the 2 GB size
          # cap protects the node's 40 GiB disk if something produces far more data
          # than expected.
          retention     = "6h"
          retentionSize = "2GB"
        }
      }

      grafana = {
        "grafana.ini" = {
          # Anyone who can open Grafana may view dashboards without signing in, as a
          # Viewer (read-only: no editing, no settings, no data-source changes).
          # Grafana has no public address: it is reached only through
          # kubectl port-forward on 127.0.0.1, which needs cluster-admin access to the
          # cluster. So the documentation captures need no password in any command or
          # file.
          "auth.anonymous" = {
            enabled  = true
            org_name = "Main Org."
            org_role = "Viewer"
            # Anonymous viewers are not shown the Grafana version.
            hide_version = true
          }
          # Do not contact grafana.com.
          analytics = {
            check_for_updates        = false
            check_for_plugin_updates = false
            reporting_enabled        = false
          }
          news = {
            news_feed_enabled = false
          }
          # No live (websocket) updates: the captures load a fixed time range, and the
          # headless browser then has no open connection that keeps it waiting.
          live = {
            max_connections = 0
          }
        }
        sidecar = {
          dashboards = {
            # The chart default (ALL) makes the sidecar read dashboard ConfigMaps in
            # every namespace. Advisory GHSA-w924-56xw-8jfv (fixed in Grafana chart
            # 15.0.0, kube-prometheus-stack 95) shows the sidecar could send the admin
            # credentials to a URL taken from such a ConfigMap. Reading only this
            # namespace keeps that input under our control on chart 93.3.0.
            searchNamespace = local.monitoring_namespace
          }
        }
      }

      # One per node (a DaemonSet), so its request is multiplied by the node count.
      prometheus-node-exporter = {
        resources = {
          requests = {
            cpu    = "20m"
            memory = "32Mi"
          }
          limits = {
            memory = "64Mi"
          }
        }
      }
    }),
  ]

  wait    = true
  timeout = 900

  # The Grafana pod needs its admin Secret before it can start. On destroy, the chart is
  # removed before the namespace and the cluster. Run infra/kubernetes/eks/remove.ps1
  # first: it deletes the GeoPulse monitoring objects while the operator still runs.
  depends_on = [kubernetes_secret_v1.grafana_admin, module.eks]
}
