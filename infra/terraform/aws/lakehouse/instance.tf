# The one machine that runs Spark (in Docker, from the same Dockerfile.streaming the EKS
# jobs use), and runs the whole session by itself.
#
# Self-running: the start-up script (user_data.sh.tftpl) downloads the code archive
# that Terraform uploaded (storage.tf), checks its SHA-256 against the one fixed in this
# plan, and starts infra/lakehouse/remote.sh session. That builds the images, runs
# python -m streaming.lakehouse.main with var.run_arguments, writes a status file and
# the logs to the session prefix every two minutes, and shuts the machine down when the
# run ends, whether it succeeded or not. Nothing has to reach the machine, so a
# Systems Manager problem cannot block the session (it stays available for debugging).
#
# Capacity: an EC2 Fleet of type "instant" makes one synchronous attempt to start one
# machine from any of var.instance_types in any of var.availability_zones, choosing the
# pool with the best mix of price and spare capacity (price-capacity-optimized). It never
# replaces a machine: when the machine shuts down at the end of the run, nothing starts
# again. If no pool has capacity under var.max_price_per_hour, the apply still succeeds
# but launches nothing (the provider does not treat that as an error), so
# session.ps1 -Action Verify checks that a machine exists. Next step then: destroy, or
# set use_spot = false (on-demand) and plan again.
#
# Spot: about a third of the on-demand price, but AWS can take the machine back with
# two minutes' notice. The machine is then terminated with its disk; the tables on S3
# stay as they were after their last commit, and each step records its result in the
# lakehouse_results table, so a new apply reruns only the unfinished steps.
#
# Safety net: the machine also shuts itself down after max_hours. Shutdown means
# terminate here (always for one-time Spot; set below for on-demand), so that ends the
# billing for it and its disk.

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

locals {
  code_sha256 = filesha256(var.code_archive)
}

resource "aws_launch_template" "machine" {
  name                   = local.name
  image_id               = data.aws_ssm_parameter.al2023.value
  vpc_security_group_ids = [aws_security_group.machine.id]
  update_default_version = true

  # On-demand only: AWS refuses to set this on a Spot machine (UnsupportedOperation),
  # because a one-time Spot machine already terminates when it shuts itself down.
  instance_initiated_shutdown_behavior = var.use_spot ? null : "terminate"

  iam_instance_profile {
    arn = aws_iam_instance_profile.machine.arn
  }

  # IMDSv2 only. Hop limit 2 so code inside a Docker container (one network hop
  # further) can still get the machine's role credentials.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  block_device_mappings {
    device_name = "/dev/xvda" # the root disk of Amazon Linux 2023

    ebs {
      volume_type           = "gp3"
      volume_size           = var.disk_gb
      encrypted             = true
      delete_on_termination = true
    }
  }

  # Named, so the leftover check after teardown can find the machine and its disk.
  tag_specifications {
    resource_type = "instance"
    tags          = merge(local.tags, { Name = local.name })
  }

  tag_specifications {
    resource_type = "volume"
    tags          = merge(local.tags, { Name = local.name })
  }

  # The bucket name (with the account ID) is not in the script: the machine works it out.
  user_data = base64encode(templatefile("${path.module}/user_data.sh.tftpl", {
    region         = var.region
    bucket_prefix  = var.data_bucket_prefix
    session_prefix = local.session_prefix
    database       = var.lake_database
    workgroup      = local.name
    code_sha256    = local.code_sha256
    run_arguments  = var.run_arguments
    max_minutes    = var.max_hours * 60
  }))

  tags = { Name = local.name }

  lifecycle {
    # A newer Amazon Linux image must not change the template mid-session.
    ignore_changes = [image_id]
  }
}

resource "aws_ec2_fleet" "machine" {
  type = "instant"

  # Destroy terminates the machine if it is still running. (The provider does not wait
  # for that with instant fleets; session.ps1 -Action RemoveData checks it first.)
  terminate_instances = true

  launch_template_config {
    launch_template_specification {
      launch_template_id = aws_launch_template.machine.id
      version            = aws_launch_template.machine.latest_version
    }

    # Every allowed type in every allowed zone: 10 x 5 = 50 pools to choose from.
    dynamic "override" {
      for_each = setproduct(var.instance_types, values(aws_subnet.public)[*].id)

      content {
        instance_type = override.value[0]
        subnet_id     = override.value[1]
      }
    }
  }

  target_capacity_specification {
    default_target_capacity_type = var.use_spot ? "spot" : "on-demand"
    total_target_capacity        = 1
  }

  # single_instance_type: the provider always sends a minimum target capacity (0 when
  # not set) with these blocks, and AWS accepts one only for a single-type or
  # single-zone fleet (InvalidParameterCombination otherwise). With one machine it
  # changes nothing: the fleet still chooses among every type and zone above.
  spot_options {
    allocation_strategy            = "price-capacity-optimized"
    instance_interruption_behavior = "terminate"
    max_total_price                = var.max_price_per_hour
    single_instance_type           = true
  }

  on_demand_options {
    allocation_strategy  = "lowestPrice"
    max_total_price      = var.max_price_per_hour
    single_instance_type = true
  }

  tags = { Name = local.name }

  # The code must be on S3, and the role allowed to read it, before the machine starts.
  depends_on = [aws_s3_object.code, aws_iam_role_policy.machine, aws_route_table_association.public]

  lifecycle {
    # An instant fleet cannot be modified after it is created: any change to the
    # template (new code, other arguments) means a new fleet.
    replace_triggered_by = [aws_launch_template.machine.latest_version]
  }
}
