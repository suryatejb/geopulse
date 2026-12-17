# A tiny VPC of its own: one public subnet in each allowed zone (subnets are free; the
# machine starts in only one of them), an internet gateway, and no NAT gateway (a NAT
# gateway costs about $0.045 an hour; the machine has a public IP instead).
#
# Nothing can connect in: the security group has no inbound rules, and there is no SSH
# key. The machine needs no connection from me: it runs the whole session by itself
# (instance.tf) and reports to S3. The SSM agent on it makes outbound HTTPS connections,
# so Systems Manager stays available for debugging.
# Outbound traffic: HTTPS and HTTP only, for S3, Glue, Athena, SSM, Docker Hub, Maven
# Central, PyPI and the Ubuntu package mirrors.

locals {
  tags = {
    project      = "geopulse"
    component    = "lakehouse"
    "managed-by" = "terraform"
  }
  name = "geopulse-lakehouse"
}

resource "aws_vpc" "this" {
  cidr_block           = var.vpc_cidr
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = { Name = local.name }
}

resource "aws_internet_gateway" "this" {
  vpc_id = aws_vpc.this.id

  tags = { Name = local.name }
}

resource "aws_subnet" "public" {
  for_each = { for index, zone in var.availability_zones : zone => index }

  vpc_id                  = aws_vpc.this.id
  availability_zone       = each.key
  cidr_block              = cidrsubnet(var.vpc_cidr, 8, each.value)
  map_public_ip_on_launch = true

  tags = { Name = "${local.name}-public-${each.key}" }
}

resource "aws_route_table" "public" {
  vpc_id = aws_vpc.this.id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.this.id
  }

  tags = { Name = "${local.name}-public" }
}

resource "aws_route_table_association" "public" {
  for_each = aws_subnet.public

  subnet_id      = each.value.id
  route_table_id = aws_route_table.public.id
}

# Free gateway endpoint: S3 traffic stays on the AWS network instead of going out
# through the internet gateway.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.this.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.public.id]

  tags = { Name = "${local.name}-s3" }
}

resource "aws_security_group" "machine" {
  name        = local.name
  description = "GeoPulse lakehouse machine: no inbound rules; outbound only"
  vpc_id      = aws_vpc.this.id

  tags = { Name = local.name }
}

resource "aws_vpc_security_group_egress_rule" "https" {
  security_group_id = aws_security_group.machine.id
  description       = "HTTPS: AWS APIs, SSM, Docker Hub, Maven Central, PyPI"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

# The Ubuntu base image of Dockerfile.streaming fetches its packages over plain HTTP
# (apt checks their signatures).
resource "aws_vpc_security_group_egress_rule" "http" {
  security_group_id = aws_security_group.machine.id
  description       = "HTTP: Ubuntu package mirrors during the image build"
  ip_protocol       = "tcp"
  from_port         = 80
  to_port           = 80
  cidr_ipv4         = "0.0.0.0/0"
}
