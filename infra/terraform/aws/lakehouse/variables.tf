variable "region" {
  description = "AWS region."
  type        = string
  default     = "us-east-1"
}

variable "availability_zones" {
  description = "Zones that get a subnet (subnets are free), so a candidate in any of them changes nothing but the machine. us-east-1e is left out: it offers few of the newer types."
  type        = list(string)
  default     = ["us-east-1a", "us-east-1b", "us-east-1c", "us-east-1d", "us-east-1f"]

  validation {
    condition     = length(var.availability_zones) >= 1 && length(var.availability_zones) <= 6
    error_message = "Give 1 to 6 zones."
  }
}

variable "availability_zone" {
  description = "The zone of this plan's machine: one of availability_zones, chosen by session.ps1 -Action Preflight. us-east-1f is where the first session got a machine at once."
  type        = string
  default     = "us-east-1f"

  validation {
    condition     = contains(var.availability_zones, var.availability_zone)
    error_message = "Use one of availability_zones."
  }
}

variable "vpc_cidr" {
  description = "Address range of this stack's own VPC (different from the EKS stack's 10.40.0.0/16, so both can exist at once)."
  type        = string
  default     = "10.41.0.0/16"
}

variable "instance_type" {
  description = "The machine of this plan, chosen by session.ps1 -Action Preflight. Allowed: x86 general-purpose types (the Docker image is built for x86) with 16 vCPUs and 64 GiB of memory, so the Spark settings in infra/lakehouse/remote.sh (44 GiB driver, 16 cores) fit every one of them. No burstable or flex types: Spark keeps the CPU busy for hours."
  type        = string
  default     = "m6i.4xlarge"

  validation {
    condition     = contains(["m6i.4xlarge", "m6a.4xlarge", "m7i.4xlarge", "m7a.4xlarge", "m5.4xlarge"], var.instance_type)
    error_message = "Use m6i, m6a, m7i, m7a or m5 in the 4xlarge size (16 vCPUs, 64 GiB); keep in step with -InstanceTypes in infra/lakehouse/session.ps1."
  }
}

variable "max_price_per_hour" {
  description = "The most a Spot machine may cost, in US dollars an hour (AWS refuses the launch rather than pay more). 0.80 is just above m6i.4xlarge on-demand ($0.768), about three times its recent Spot price."
  type        = string
  default     = "0.80"

  validation {
    condition     = can(regex("^[0-9]+(\\.[0-9]+)?$", var.max_price_per_hour)) && tonumber(var.max_price_per_hour) > 0 && tonumber(var.max_price_per_hour) <= 1.5
    error_message = "Use a price above 0 and at most 1.5 dollars an hour."
  }
}

variable "use_spot" {
  description = "Run the machine on Spot (about a third of the on-demand price; AWS may take it back with 2 minutes' notice). Set to false for on-demand (a separate, approved plan) if no candidate gets Spot capacity, or Spot keeps interrupting. The on-demand quota (20 vCPUs) fits the 16-vCPU machine."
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
  description = "Safety net: the machine shuts itself down (which terminates it and deletes its disk) this many hours after it starts, even if the run hangs or teardown is forgotten. Normally it shuts down by itself as soon as the run ends."
  type        = number
  default     = 6

  validation {
    condition     = var.max_hours >= 1 && var.max_hours <= 12
    error_message = "Use 1 to 12 hours."
  }
}

variable "code_archive" {
  description = "The code the machine runs: a git archive of one commit, made by infra/lakehouse/session.ps1 -Action Package. Terraform uploads it to the session prefix, and the machine checks its SHA-256 (fixed in the plan) before running it. Relative to this folder, so no local path appears in the plan."
  type        = string
  default     = "../../../../.geopulse/lakehouse/code/geopulse.tar.gz"
}

variable "run_arguments" {
  description = "Arguments of python -m streaming.lakehouse.main, run once by the machine after it builds the images. The default is the at-scale run: 15,000 vehicles for 7 days at one ping per 5 seconds, about 200 million rows."
  type        = string
  default     = "all --vehicles 15000 --days 7 --interval 5 --baseline-files 10000 --repeats 3 --athena-repeats 1"

  validation {
    condition     = can(regex("^(all|experiments|features|wap)( [a-z0-9.-]+)*$", var.run_arguments))
    error_message = "Start with all, experiments, features or wap; then only lower-case letters, digits, dots and hyphens, separated by single spaces."
  }
}
