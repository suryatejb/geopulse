resource "helm_release" "keda" {
  name             = "keda"
  repository       = "https://kedacore.github.io/charts"
  chart            = "keda"
  version          = "2.21.1"
  namespace        = "keda"
  create_namespace = true
  wait             = true
  atomic           = true
  timeout          = 300
}

resource "helm_release" "writer_scaling" {
  name      = "geopulse-writer-scaling"
  chart     = "${path.module}/charts/writer-scaling"
  namespace = "geopulse"
  wait      = true
  atomic    = true
  timeout   = 120

  depends_on = [helm_release.keda]
}
