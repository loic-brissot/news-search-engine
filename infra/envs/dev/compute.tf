data "aws_ssm_parameter" "al2023_arm64" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  node_user_data = <<-EOF
    #!/usr/bin/env bash
    set -euo pipefail

    # Ensure Docker, AWS CLI, and SSM agent are installed and enabled on AL2023 ARM64.
    dnf update -y -q
    dnf install -y -q docker awscli-2

    mkdir -p /etc/docker /opt/nse /opt/nse/data
    chmod 0755 /opt/nse /opt/nse/data

    cat >/etc/docker/daemon.json <<'JSON'
    {
      "live-restore": true,
      "log-driver": "json-file",
      "log-opts": {
        "max-size": "10m",
        "max-file": "3"
      }
    }
    JSON

    systemctl enable --now docker
    systemctl enable --now amazon-ssm-agent

    # Install Docker Compose v2 CLI plugin if not already provided by distro packages.
    COMPOSE_PLUGIN_DIR="/usr/local/lib/docker/cli-plugins"
    COMPOSE_BIN="$${COMPOSE_PLUGIN_DIR}/docker-compose"
    if ! docker compose version >/dev/null 2>&1; then
      mkdir -p "$${COMPOSE_PLUGIN_DIR}"
      curl -fsSL "https://github.com/docker/compose/releases/download/v2.32.4/docker-compose-linux-aarch64" -o "$${COMPOSE_BIN}"
      chmod +x "$${COMPOSE_BIN}"
    fi

    usermod -aG docker ec2-user || true
    if id ssm-user >/dev/null 2>&1; then
      usermod -aG docker ssm-user || true
    fi
  EOF
}

# Single EC2 node running all Docker Compose services (docs/architecture.md D6, §7, §8).
resource "aws_instance" "node" {
  ami                         = data.aws_ssm_parameter.al2023_arm64.value
  instance_type               = "t4g.medium"
  subnet_id                   = aws_subnet.public.id
  vpc_security_group_ids      = [aws_security_group.node.id]
  iam_instance_profile        = aws_iam_instance_profile.node.name
  associate_public_ip_address = true
  ebs_optimized               = true
  monitoring                  = false

  user_data                   = local.node_user_data
  user_data_replace_on_change = false

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
    instance_metadata_tags      = "enabled"
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = 40
    encrypted             = true
    delete_on_termination = true

    tags = {
      Name = "${var.project}-${var.environment}-node-root"
    }
  }

  tags = {
    Name = "${var.project}-${var.environment}-node"
  }

  lifecycle {
    # Prevent routine AWS AL2023 SSM AMI releases from replacing the stateful single node.
    ignore_changes = [ami]
  }
}
