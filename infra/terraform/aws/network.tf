locals {
  tags = {
    project      = "geopulse"
    "managed-by" = "terraform"
  }

  # The node AZ comes first: the single NAT gateway is placed in the first public subnet,
  # and the node groups use the first private subnet, so node traffic never crosses zones.
  azs = [var.node_az, var.secondary_az]
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 6.9"

  name = var.cluster_name
  cidr = var.vpc_cidr
  azs  = local.azs

  # Large private subnets: the VPC CNI gives every pod its own VPC IP address.
  private_subnets = [cidrsubnet(var.vpc_cidr, 3, 0), cidrsubnet(var.vpc_cidr, 3, 1)]   # /19 each
  public_subnets  = [cidrsubnet(var.vpc_cidr, 8, 96), cidrsubnet(var.vpc_cidr, 8, 97)] # /24 each

  enable_nat_gateway     = true
  single_nat_gateway     = true
  one_nat_gateway_per_az = false

  enable_dns_hostnames = true
  enable_dns_support   = true

  # Tags the AWS Load Balancer Controller uses to find subnets (installed in a later stage).
  public_subnet_tags = {
    "kubernetes.io/role/elb" = "1"
  }
  private_subnet_tags = {
    "kubernetes.io/role/internal-elb" = "1"
  }

  tags = local.tags
}

# Free gateway endpoint: S3 traffic from private subnets bypasses the NAT gateway,
# which would otherwise charge per GB processed.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = module.vpc.vpc_id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = concat(module.vpc.private_route_table_ids, module.vpc.public_route_table_ids)

  tags = {
    Name = "${var.cluster_name}-s3"
  }
}
