mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = {
      account_id = "123456789012"
      arn        = "arn:aws:iam::123456789012:root"
      user_id    = "AIDACKCEVSQ6C2EXAMPLE"
    }
  }

  mock_data "aws_region" {
    defaults = {
      region = "eu-west-1"
    }
  }

  mock_data "aws_availability_zones" {
    defaults = {
      names = ["eu-west-1a", "eu-west-1b", "eu-west-1c"]
    }
  }

  mock_data "aws_ssm_parameter" {
    defaults = {
      value = "ami-0123456789abcdef0"
    }
  }

  mock_data "aws_kms_alias" {
    defaults = {
      target_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/12345678-1234-1234-1234-123456789012"
    }
  }

  mock_data "aws_iam_policy_document" {
    defaults = {
      json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}"
    }
  }
}

mock_provider "random" {}

variables {
  alert_email = "alerts@example.com"
}

run "compute_imds_ebs_and_instance_baseline" {
  command = plan

  assert {
    condition     = aws_instance.node.instance_type == "t4g.medium"
    error_message = "EC2 instance type must be t4g.medium."
  }

  assert {
    condition     = aws_instance.node.associate_public_ip_address == true
    error_message = "EC2 instance must have an egress-only public IPv4 address."
  }

  assert {
    condition     = aws_instance.node.metadata_options[0].http_endpoint == "enabled"
    error_message = "IMDS endpoint must be enabled."
  }

  assert {
    condition     = aws_instance.node.metadata_options[0].http_tokens == "required"
    error_message = "IMDSv2 must be required."
  }

  assert {
    condition     = aws_instance.node.metadata_options[0].http_put_response_hop_limit == 2
    error_message = "IMDSv2 hop limit must be 2 so Docker containers can reach the instance role."
  }

  assert {
    condition     = aws_instance.node.root_block_device[0].volume_type == "gp3"
    error_message = "Root EBS volume must be gp3."
  }

  assert {
    condition     = aws_instance.node.root_block_device[0].volume_size == 40
    error_message = "Root EBS volume size must be 40 GB."
  }

  assert {
    condition     = aws_instance.node.root_block_device[0].encrypted == true
    error_message = "Root EBS volume must be encrypted."
  }

  assert {
    condition     = aws_iam_role.node.path == "/apps/news-search-engine/"
    error_message = "IAM node role must use /apps/news-search-engine/ path."
  }

  assert {
    condition     = aws_iam_role.node.permissions_boundary == "arn:aws:iam::123456789012:policy/NewsSearchEngineBoundary"
    error_message = "IAM node role must attach NewsSearchEngineBoundary."
  }

  assert {
    condition     = aws_iam_instance_profile.node.path == "/apps/news-search-engine/"
    error_message = "IAM instance profile must use /apps/news-search-engine/ path."
  }
}

run "secrets_ecr_alerting_and_budget" {
  command = plan

  assert {
    condition     = aws_ssm_parameter.postgres_password.type == "SecureString"
    error_message = "Postgres password SSM parameter must be SecureString."
  }

  assert {
    condition     = aws_ssm_parameter.ui_basic_auth_username.type == "SecureString"
    error_message = "UI Basic auth username SSM parameter must be SecureString."
  }

  assert {
    condition     = aws_ssm_parameter.ui_basic_auth_password.type == "SecureString"
    error_message = "UI Basic auth password SSM parameter must be SecureString."
  }

  assert {
    condition     = aws_ecr_repository.app.image_tag_mutability == "IMMUTABLE"
    error_message = "ECR repository tags should be IMMUTABLE."
  }

  assert {
    condition     = aws_ecr_repository.app.image_scanning_configuration[0].scan_on_push == true
    error_message = "ECR repository must enable scan_on_push."
  }

  assert {
    condition = alltrue([
      for lg in aws_cloudwatch_log_group.services : lg.retention_in_days == 14
    ])
    error_message = "All CloudWatch log groups must retain logs for 14 days."
  }

  assert {
    condition     = aws_cloudwatch_metric_alarm.ec2_auto_recovery.metric_name == "StatusCheckFailed_System"
    error_message = "EC2 auto-recovery alarm must monitor StatusCheckFailed_System."
  }

  assert {
    condition     = aws_budgets_budget.weekly_ceiling.limit_amount == "80" && aws_budgets_budget.weekly_ceiling.time_unit == "MONTHLY"
    error_message = "Budget must enforce the $80/month ($20/week x 4) ceiling."
  }

  assert {
    condition = toset([
      for n in aws_budgets_budget.weekly_ceiling.notification : n.threshold
      if n.notification_type == "FORECASTED"
    ]) == toset([50, 80, 100])
    error_message = "Budget must notify on FORECASTED spend at 50%, 80%, and 100%."
  }
}
