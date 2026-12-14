terraform {
  required_version = ">= 1.10.0, < 2.0.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }

  # This stack keeps its own state in a local terraform.tfstate file (git-ignored):
  # it creates the bucket that every other stack stores its state in.
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      project      = "geopulse"
      "managed-by" = "terraform"
      stack        = "bootstrap"
    }
  }
}
