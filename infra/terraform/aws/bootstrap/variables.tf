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
