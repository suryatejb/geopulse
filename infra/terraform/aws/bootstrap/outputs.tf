output "state_bucket_name" {
  description = "S3 bucket that stores Terraform state for the main stack."
  value       = aws_s3_bucket.state.bucket
}

output "backend_hcl" {
  description = "Contents for infra/terraform/aws/backend.hcl (git-ignored)."
  value       = <<-EOT
    bucket = "${aws_s3_bucket.state.bucket}"
  EOT
}
