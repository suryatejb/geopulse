output "cluster_name" {
  description = "EKS cluster name."
  value       = module.eks.cluster_name
}

output "region" {
  description = "AWS region."
  value       = var.region
}

output "configure_kubectl" {
  description = "Run this to point kubectl at the cluster (writes to ~/.kube/config, outside the repo)."
  value       = "aws eks update-kubeconfig --region ${var.region} --name ${module.eks.cluster_name}"
}

output "node_az" {
  description = "The availability zone holding all nodes and EBS volumes."
  value       = var.node_az
}

output "ecr_registry" {
  description = "Registry host for docker login and image names."
  value       = split("/", aws_ecr_repository.this["geopulse-api"].repository_url)[0]
}

output "ecr_repository_urls" {
  description = "Push and pull URLs for each image repository."
  value       = { for name, repo in aws_ecr_repository.this : name => repo.repository_url }
}
