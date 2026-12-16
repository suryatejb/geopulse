output "state_bucket_name" {
  description = "S3 bucket that stores Terraform state for the main stack."
  value       = aws_s3_bucket.state.bucket
}

output "ecr_registry" {
  description = "Registry host for docker login and image names."
  value       = split("/", aws_ecr_repository.this["geopulse-api"].repository_url)[0]
}

output "ecr_repository_urls" {
  description = "Push and pull URLs for each image repository."
  value       = { for name, repo in aws_ecr_repository.this : name => repo.repository_url }
}

output "backend_hcl" {
  description = "Contents for infra/terraform/aws/backend.hcl (git-ignored)."
  value       = <<-EOT
    bucket = "${aws_s3_bucket.state.bucket}"
  EOT
}

output "data_bucket_name" {
  description = "S3 bucket for Spark checkpoints (Stage 5) and the data lake (Stage 6)."
  value       = aws_s3_bucket.data.bucket
}
