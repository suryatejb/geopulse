terraform {
  required_version = ">= 1.10.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.9"
    }
  }

  # Remote state in the bootstrap bucket, next to (not inside) the EKS stack's state.
  # The bucket name lives in backend.hcl (git-ignored), the same file the EKS stack uses:
  #   terraform init -backend-config=../backend.hcl
  backend "s3" {
    key          = "geopulse/aws/lakehouse/terraform.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = local.tags
  }
}
