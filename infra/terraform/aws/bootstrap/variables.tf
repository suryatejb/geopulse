variable "region" {
  description = "AWS region for the state bucket."
  type        = string
  default     = "us-east-1"
}

variable "budget_email" {
  description = "Email address that receives the monthly cost alerts. Put it in terraform.tfvars (git-ignored)."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_email))
    error_message = "budget_email must be an email address."
  }
}

variable "budget_limits_usd" {
  description = "Monthly cost thresholds, in US dollars, that each send an alert email."
  type        = list(number)
  default     = [20, 50]
}

variable "data_bucket_prefix" {
  description = "First part of the data bucket's name; the account ID is appended to make it globally unique. Must match data_bucket_prefix in the main stack (infra/terraform/aws)."
  type        = string
  default     = "geopulse-data"

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{2,49}$", var.data_bucket_prefix))
    error_message = "Use 3 to 50 lowercase letters, digits or hyphens, starting with a letter or digit."
  }
}
