# AWS Load Balancer Controller: turns Kubernetes Ingress objects into Application Load
# Balancers. It receives AWS permissions through EKS Pod Identity (no access keys).

locals {
  # The chart version and the IAM policy file must match: each controller release
  # publishes its own policy (docs/install/iam_policy.json in the controller repository).
  lb_controller_chart_version = "3.8.0"
  lb_controller_policy_file   = "${path.module}/policies/aws-load-balancer-controller-v3.8.0.json"
  lb_controller_sa            = "aws-load-balancer-controller"
}

module "lb_controller_pod_identity" {
  source  = "terraform-aws-modules/eks-pod-identity/aws"
  version = "~> 2.12"

  name = "${var.cluster_name}-aws-lb-controller"

  # The official policy for this controller version, rather than the module's built-in
  # copy, so permissions always match the installed release.
  attach_custom_policy    = true
  source_policy_documents = [file(local.lb_controller_policy_file)]

  associations = {
    controller = {
      cluster_name    = module.eks.cluster_name
      namespace       = "kube-system"
      service_account = local.lb_controller_sa
    }
  }

  tags = local.tags
}

resource "helm_release" "aws_load_balancer_controller" {
  name       = "aws-load-balancer-controller"
  repository = "https://aws.github.io/eks-charts"
  chart      = "aws-load-balancer-controller"
  version    = local.lb_controller_chart_version
  namespace  = "kube-system"

  values = [yamlencode({
    clusterName = module.eks.cluster_name
    # Set explicitly so the controller does not need to query instance metadata.
    region = var.region
    vpcId  = module.vpc.vpc_id

    serviceAccount = {
      create = true
      name   = local.lb_controller_sa
    }

    # Only Ingress (ALB) is used. Without this, every new Service would depend on the
    # controller's webhook being up.
    enableServiceMutatorWebhook = false

    # Tag every load balancer, target group and security group the controller creates,
    # so the leftover checks can find them after a destroy.
    defaultTags = {
      project      = local.tags.project
      "managed-by" = "aws-load-balancer-controller"
    }
  })]

  wait    = true
  timeout = 600

  # The Pod Identity association must exist before the controller pods start, or they
  # get no AWS credentials. On destroy, the controller is removed before the cluster.
  depends_on = [
    module.eks,
    module.lb_controller_pod_identity,
  ]
}
