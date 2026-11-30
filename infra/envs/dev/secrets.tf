resource "random_password" "postgres_password" {
  length  = 32
  special = false
}

resource "random_password" "ui_password" {
  length  = 32
  special = false
}

resource "aws_ssm_parameter" "postgres_password" {
  name        = "/nse/postgres_password"
  description = "Generated PostgreSQL password for news-search-engine."
  type        = "SecureString"
  value       = random_password.postgres_password.result

  tags = {
    Name = "nse-postgres-password"
  }
}

resource "aws_ssm_parameter" "ui_basic_auth_username" {
  name        = "/nse/ui_basic_auth_username"
  description = "HTTP Basic auth username for the news-search-engine web UI."
  type        = "SecureString"
  value       = "nse"

  tags = {
    Name = "nse-ui-basic-auth-username"
  }
}

resource "aws_ssm_parameter" "ui_basic_auth_password" {
  name        = "/nse/ui_basic_auth_password"
  description = "Generated HTTP Basic auth password for the news-search-engine web UI."
  type        = "SecureString"
  value       = random_password.ui_password.result

  tags = {
    Name = "nse-ui-basic-auth-password"
  }
}
