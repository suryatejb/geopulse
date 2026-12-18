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
# Capacity: one plain instance of var.instance_type in var.availability_zone.
# session.ps1 -Action Preflight ranks up to three (type, zone) candidates by Spot
# placement score and price; -Action Launch applies the first one's reviewed plan and,
# only if AWS has no capacity for it, plans and applies the next one (each changing
# nothing but this machine). An EC2 Fleet was tried first and dropped: the provider
# always sends a minimum target capacity of 0 with it, which AWS rejects.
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

resource "aws_instance" "machine" {
  ami                    = data.aws_ssm_parameter.al2023.value
  instance_type          = var.instance_type
  subnet_id              = aws_subnet.public[var.availability_zone].id
  vpc_security_group_ids = [aws_security_group.machine.id]
  iam_instance_profile   = aws_iam_instance_profile.machine.name
  monitoring             = false

  # On-demand only: AWS refuses to set this on a Spot machine (UnsupportedOperation),
  # because a one-time Spot machine already terminates when it shuts itself down.
  instance_initiated_shutdown_behavior = var.use_spot ? null : "terminate"

  dynamic "instance_market_options" {
    for_each = var.use_spot ? [1] : []

    content {
      market_type = "spot"

      spot_options {
        spot_instance_type             = "one-time"
        instance_interruption_behavior = "terminate"
        max_price                      = var.max_price_per_hour
      }
    }
  }

  # IMDSv2 only. Hop limit 2 so code inside a Docker container (one network hop
  # further) can still get the machine's role credentials.
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.disk_gb
    encrypted             = true
    delete_on_termination = true

    # Named, so the leftover check after teardown can look for it.
    tags = merge(local.tags, { Name = local.name })
  }

  # The bucket name (with the account ID) is not in the script: the machine works it out.
  user_data = templatefile("${path.module}/user_data.sh.tftpl", {
    region         = var.region
    bucket_prefix  = var.data_bucket_prefix
    session_prefix = local.session_prefix
    database       = var.lake_database
    workgroup      = local.name
    code_sha256    = local.code_sha256
    run_arguments  = var.run_arguments
    max_minutes    = var.max_hours * 60
  })

  user_data_replace_on_change = true

  tags = { Name = local.name }

  # The code must be on S3, and the role allowed to read it, before the machine starts.
  depends_on = [aws_s3_object.code, aws_iam_role_policy.machine, aws_route_table_association.public]

  lifecycle {
    # A newer Amazon Linux image must not replace a running machine mid-session.
    ignore_changes = [ami]
  }
}
