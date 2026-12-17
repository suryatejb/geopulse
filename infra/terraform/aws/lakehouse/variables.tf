variable "region" {
  description = "AWS region."
  type        = string
  default     = "us-east-1"
}

variable "availability_zone" {
  description = "The one zone that holds the subnet and the machine. us-east-1f because on the first session AWS had no m6i.4xlarge capacity in us-east-1a and named 1b, 1c, 1d and 1f instead. If Spot has no capacity for the instance type here, try another zone or set use_spot = false."
  type        = string
  default     = "us-east-1f"
}

variable "vpc_cidr" {
  description = "Address range of this stack's own VPC (different from the EKS stack's 10.40.0.0/16, so both can exist at once)."
  type        = string
  default     = "10.41.0.0/16"
}

variable "instance_type" {
  description = "The one machine that runs Spark. m6i.4xlarge: 16 vCPUs and 64 GiB of memory, so one Spark driver can hold the shuffles of a few hundred million rows, and the CPU-bound steps (generating rows, the H3 lookup, rewrites) run on twice the cores of an r6i.2xlarge for about the same cost per session."
  type        = string
  default     = "m6i.4xlarge"
}

variable "use_spot" {
  description = "Run the machine on Spot (about a third of the on-demand price; AWS may take it back with 2 minutes' notice). Set to false for on-demand if Spot has no capacity or keeps interrupting."
  type        = bool
  default     = true
}

variable "disk_gb" {
  description = "Size of the machine's only disk (gp3, encrypted): the OS, the Docker image (about 3 GB) and Spark's shuffle spill."
  type        = number
  default     = 100

  validation {
    condition     = var.disk_gb >= 30 && var.disk_gb <= 500
    error_message = "Use 30 to 500 GB."
  }
}

variable "data_bucket_prefix" {
  description = "First part of the data bucket's name (created by the bootstrap stack); the account ID is appended. Must match data_bucket_prefix in infra/terraform/aws/bootstrap."
  type        = string
  default     = "geopulse-data"
}

variable "lake_database" {
  description = "The Glue database this stack creates for the experiment tables (not the EKS stack's database)."
  type        = string
  default     = "geopulse_lakehouse"

  validation {
    condition     = can(regex("^[a-z][a-z0-9_]{0,63}$", var.lake_database))
    error_message = "Use 1-64 lower-case letters, digits or underscores, starting with a letter."
  }
}

variable "athena_scan_limit_gb" {
  description = "Athena cancels any query in this stack's workgroup that would scan more than this many GB. 20 GB costs at most about $0.10 at $5 per TB, and is above a full scan of the 200M-row table, so a full scan can still finish, but a runaway query cannot."
  type        = number
  default     = 20

  validation {
    condition     = var.athena_scan_limit_gb >= 1 && var.athena_scan_limit_gb <= 100
    error_message = "Use 1 to 100 GB."
  }
}

variable "max_hours" {
  description = "The machine shuts itself down (and, being set to terminate on shutdown, is deleted with its disk) this many hours after it starts, even if teardown is forgotten."
  type        = number
  default     = 6

  validation {
    condition     = var.max_hours >= 1 && var.max_hours <= 12
    error_message = "Use 1 to 12 hours."
  }
}
