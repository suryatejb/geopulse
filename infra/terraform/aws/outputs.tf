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

output "api_allowed_cidrs" {
  description = "CIDRs allowed to reach the EKS API and the GeoPulse ALB (read by infra/kubernetes/eks/deploy.ps1)."
  value       = var.api_allowed_cidrs
}

output "alb_hostname_command" {
  description = "After infra/kubernetes/eks/deploy.ps1: prints the ALB address for the GeoPulse API."
  value       = "kubectl -n geopulse get ingress geopulse-api -o jsonpath='{.status.loadBalancer.ingress[0].hostname}'"
}

output "spark_checkpoint_location" {
  description = "Where the live-statistics job keeps its checkpoint this session (read by infra/kubernetes/eks/deploy.ps1; deleted by remove.ps1)."
  value       = "s3a://${local.data_bucket_name}/${local.spark_checkpoint_prefix}"
}

output "spark_checkpoint_prefix" {
  description = "This session's checkpoint prefix inside the data bucket."
  value       = local.spark_checkpoint_prefix
}

output "data_bucket_name" {
  description = "The data bucket (created by the bootstrap stack)."
  value       = local.data_bucket_name
}

output "lake_warehouse" {
  description = "Where this session's Iceberg tables keep their files (read by infra/kubernetes/eks/deploy.ps1; deleted by remove.ps1)."
  value       = local.lake_warehouse
}

output "lake_prefix" {
  description = "This session's lake prefix inside the data bucket."
  value       = local.lake_prefix
}

output "lake_database" {
  description = "The Glue database holding this session's Iceberg tables."
  value       = aws_glue_catalog_database.lake.name
}

output "archiver_checkpoint_location" {
  description = "Where the lake archiver keeps its streaming checkpoint this session."
  value       = "s3a://${local.data_bucket_name}/${local.archiver_checkpoint_prefix}"
}

output "archiver_checkpoint_prefix" {
  description = "The archiver's checkpoint prefix inside the data bucket."
  value       = local.archiver_checkpoint_prefix
}

output "airflow_port_forward_command" {
  description = "Opens the Airflow UI on http://127.0.0.1:8080 (only on this computer)."
  value       = "kubectl -n ${local.airflow_namespace} port-forward --address 127.0.0.1 service/geopulse-airflow 8080:8080"
}
