variable "region" {
  description = "AWS region."
  type        = string
  default     = "us-east-1"
}

variable "cluster_name" {
  description = "EKS cluster name; also used to name the VPC."
  type        = string
  default     = "geopulse"
}

variable "kubernetes_version" {
  description = "EKS Kubernetes version. 1.36 is in standard support until 2027-08-01 and inside KEDA 2.21.1's tested range (1.34-1.36)."
  type        = string
  default     = "1.36"
}

variable "api_allowed_cidrs" {
  description = "CIDRs allowed to reach the public Kubernetes API, normally just your current IP as x.x.x.x/32. No default: you must set it."
  type        = list(string)

  validation {
    condition     = length(var.api_allowed_cidrs) > 0 && alltrue([for c in var.api_allowed_cidrs : can(cidrhost(c, 0)) && c != "0.0.0.0/0"])
    error_message = "Give at least one valid CIDR such as 203.0.113.10/32; 0.0.0.0/0 (the whole internet) is not allowed."
  }
}

variable "node_az" {
  description = "The one availability zone that holds all worker nodes, the NAT gateway and (therefore) all EBS volumes."
  type        = string
  default     = "us-east-1a"
}

variable "secondary_az" {
  description = "Second availability zone. It only holds empty subnets, because EKS and load balancers require two zones."
  type        = string
  default     = "us-east-1b"

  validation {
    condition     = var.secondary_az != var.node_az
    error_message = "secondary_az must differ from node_az."
  }
}

variable "vpc_cidr" {
  description = "Address range of the VPC."
  type        = string
  default     = "10.40.0.0/16"
}

variable "core_instance_type" {
  description = "Instance type for the core node group."
  type        = string
  default     = "m5.xlarge"
}

variable "core_desired_size" {
  description = "Number of core nodes when the cluster is created. 3 gives each Kafka broker its own node, so losing one node leaves two in-sync copies (min.insync.replicas = 2) and writes continue. Changes after creation are ignored by the node group module; scale a running cluster with the AWS CLI (see README)."
  type        = number
  default     = 3

  validation {
    condition     = var.core_desired_size >= 1 && var.core_desired_size <= 4
    error_message = "core_desired_size must be between 1 and 4 (the group's min and max)."
  }
}

variable "loadgen_instance_types" {
  description = "Spot instance types for the load-generator node group."
  type        = list(string)
  default     = ["c6i.xlarge"]
}

variable "node_disk_size_gb" {
  description = "Root disk (gp3) size for every node, in GiB. Holds container images, including the large Spark image."
  type        = number
  default     = 40
}

variable "data_bucket_prefix" {
  description = "First part of the data bucket's name (created by the bootstrap stack); the account ID is appended. Must match data_bucket_prefix in infra/terraform/aws/bootstrap."
  type        = string
  default     = "geopulse-data"
}
