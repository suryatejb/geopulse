# ---------------------------------------------------------------------------
# Container image repositories (kept between sessions, unlike the cluster)
# ---------------------------------------------------------------------------
# Images survive a cluster destroy, so a new session reuses them instead of rebuilding.
# Storage is billed per GB-month (a few cents for a handful of images).

locals {
  ecr_repositories = ["geopulse-api", "geopulse-spark", "geopulse-airflow"]
}

resource "aws_ecr_repository" "this" {
  for_each = toset(local.ecr_repositories)

  name = each.value

  # A pushed tag can never be overwritten, so every node runs exactly the image you built.
  image_tag_mutability = "IMMUTABLE"

  # Lets a deliberate destroy of this stack delete repositories that still contain images.
  # (A destroy of this stack is already blocked by prevent_destroy on the state bucket.)
  force_delete = true

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }
}

resource "aws_ecr_lifecycle_policy" "this" {
  for_each = aws_ecr_repository.this

  repository = each.value.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep only the 10 most recent images"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 10
      }
      action = {
        type = "expire"
      }
    }]
  })
}
