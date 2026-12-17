# Read by infra/lakehouse/session.ps1 (terraform output -json). Some contain the
# account ID (inside the bucket name); session.ps1 keeps them in memory and never
# writes them to a file.

output "region" {
  value = var.region
}

output "instance_id" {
  description = "The machine the fleet started; null if no pool had capacity under max_price_per_hour."
  value       = try(aws_ec2_fleet.machine.fleet_instance_set[0].instance_ids[0], null)
}

output "code_sha256" {
  description = "SHA-256 of the code archive; the machine refuses to run anything else."
  value       = local.code_sha256
}

output "run_arguments" {
  value = var.run_arguments
}

output "spot" {
  value = var.use_spot
}

output "data_bucket" {
  value = local.data_bucket_name
}

output "session_prefix" {
  description = "Everything this session writes is under this prefix of the data bucket."
  value       = local.session_prefix
}

output "warehouse" {
  value = local.warehouse
}

output "lake_database" {
  value = aws_glue_catalog_database.lake.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}
