module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 21.30"

  name               = var.cluster_name
  kubernetes_version = var.kubernetes_version

  # Public API endpoint, reachable only from api_allowed_cidrs. The private endpoint must stay on:
  # nodes reach the API through it (their NAT IP is not in the allow list).
  endpoint_public_access       = true
  endpoint_public_access_cidrs = var.api_allowed_cidrs
  endpoint_private_access      = true

  # Access entry making the identity that runs Terraform (your IAM user) a cluster admin.
  authentication_mode                      = "API"
  enable_cluster_creator_admin_permissions = true

  vpc_id = module.vpc.vpc_id
  # The control plane needs subnets in two AZs; node groups below narrow themselves to one.
  subnet_ids = module.vpc.private_subnets

  # Pods get AWS permissions through EKS Pod Identity only, so no IRSA OIDC provider.
  enable_irsa = false

  # Cost controls for a cluster recreated every session:
  # - Kubernetes secrets are still encrypted by EKS's default AWS-owned key; no paid KMS key per session.
  # - No control-plane logs, so no CloudWatch log group to pay for or leave behind.
  create_kms_key              = false
  encryption_config           = null
  enabled_log_types           = []
  create_cloudwatch_log_group = false
  deletion_protection         = false

  addons = {
    vpc-cni = {
      before_compute = true
    }
    eks-pod-identity-agent = {
      before_compute = true
    }
    kube-proxy = {}
    coredns    = {}
    aws-ebs-csi-driver = {
      pod_identity_association = [{
        role_arn        = module.ebs_csi_pod_identity.iam_role_arn
        service_account = "ebs-csi-controller-sa"
      }]
      # Tag every EBS volume the driver creates, so leftovers are easy to find after a destroy.
      configuration_values = jsonencode({
        controller = {
          extraVolumeTags = local.tags
        }
      })
    }
    metrics-server = {}
  }

  eks_managed_node_groups = {
    core = {
      ami_type       = "AL2023_x86_64_STANDARD"
      instance_types = [var.core_instance_type]
      capacity_type  = "ON_DEMAND"

      min_size     = 1
      max_size     = 4
      desired_size = var.core_desired_size

      # One AZ only: the first private subnet is in var.node_az.
      subnet_ids = [module.vpc.private_subnets[0]]

      block_device_mappings = {
        xvda = {
          device_name = "/dev/xvda"
          ebs = {
            volume_size           = var.node_disk_size_gb
            volume_type           = "gp3"
            encrypted             = true
            delete_on_termination = true
          }
        }
      }

      labels = {
        "geopulse.io/pool" = "core"
      }
    }

    loadgen = {
      ami_type       = "AL2023_x86_64_STANDARD"
      instance_types = var.loadgen_instance_types
      capacity_type  = "SPOT"

      min_size     = 0
      max_size     = 1
      desired_size = 0

      subnet_ids = [module.vpc.private_subnets[0]]

      block_device_mappings = {
        xvda = {
          device_name = "/dev/xvda"
          ebs = {
            volume_size           = var.node_disk_size_gb
            volume_type           = "gp3"
            encrypted             = true
            delete_on_termination = true
          }
        }
      }

      labels = {
        "geopulse.io/pool" = "loadgen"
      }

      # Only pods that tolerate this taint (the k6 load generator) may run here.
      taints = {
        dedicated = {
          key    = "dedicated"
          value  = "loadgen"
          effect = "NO_SCHEDULE"
        }
      }
    }
  }

  tags = local.tags
}

# IAM role that the EBS CSI controller receives through Pod Identity, allowing it to
# create, attach and delete EBS volumes. No access keys are involved.
module "ebs_csi_pod_identity" {
  source  = "terraform-aws-modules/eks-pod-identity/aws"
  version = "~> 2.12"

  name                      = "${var.cluster_name}-ebs-csi"
  attach_aws_ebs_csi_policy = true

  tags = local.tags
}
