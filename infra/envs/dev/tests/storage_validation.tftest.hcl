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

run "default_staging_retention_days_is_valid" {
  command = plan

  assert {
    condition     = var.staging_retention_days == 7
    error_message = "Default staging_retention_days should be 7."
  }
}

run "staging_retention_days_4_is_valid" {
  command = plan

  variables {
    staging_retention_days = 4
  }

  assert {
    condition     = var.staging_retention_days == 4
    error_message = "staging_retention_days = 4 should be accepted."
  }
}

run "staging_retention_days_3_is_rejected" {
  command = plan

  variables {
    staging_retention_days = 3
  }

  expect_failures = [
    var.staging_retention_days,
  ]
}

run "staging_retention_days_zero_is_rejected" {
  command = plan

  variables {
    staging_retention_days = 0
  }

  expect_failures = [
    var.staging_retention_days,
  ]
}

run "staging_retention_days_negative_is_rejected" {
  command = plan

  variables {
    staging_retention_days = -1
  }

  expect_failures = [
    var.staging_retention_days,
  ]
}

run "staging_retention_days_fractional_is_rejected" {
  command = plan

  variables {
    staging_retention_days = 3.5
  }

  expect_failures = [
    var.staging_retention_days,
  ]
}
