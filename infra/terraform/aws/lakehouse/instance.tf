# The one machine that runs Spark (in Docker, from the same Dockerfile.streaming the EKS
# jobs use).
#
# Spot: about a third of the on-demand price, but AWS can take the machine back with
# two minutes' notice when it needs the capacity. If that happens the machine is
# terminated (not stopped), its disk is deleted, and the tables on S3 stay as they were
# after their last commit. Recovery: run "terraform apply" again (it creates a new
# machine in the same session), build the image again, and rerun the same command: each
# step records its result in the lakehouse_results table and tags the table when done,
# so finished steps are skipped and only the interrupted step runs again. If Spot has no
# capacity, or interrupts twice, set use_spot = false (on-demand) and apply again.
#
# Safety net: the machine shuts itself down after max_hours; because shutdown means
# terminate here (always for one-time Spot; set below for on-demand), that also ends
# the billing for it and its disk.

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_instance" "machine" {
  ami                    = data.aws_ssm_parameter.al2023.value
  instance_type          = var.instance_type
  subnet_id              = aws_subnet.public.id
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
        # No max price: pay the current Spot price, never more than on-demand.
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

  user_data = <<-EOT
    #!/bin/bash
    set -euxo pipefail
    shutdown -h +${var.max_hours * 60} "GeoPulse lakehouse: max_hours reached"
    dnf install -y docker
    systemctl enable --now docker
    mkdir -p /data/spark /data/logs
    chown 185:185 /data/spark
  EOT

  user_data_replace_on_change = true

  tags = { Name = local.name }

  lifecycle {
    # A newer Amazon Linux image must not replace a running machine mid-session.
    ignore_changes = [ami]
  }
}
