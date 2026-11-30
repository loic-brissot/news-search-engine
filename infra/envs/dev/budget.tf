# AWS Budgets does not support a WEEKLY time_unit (only DAILY, MONTHLY, QUARTERLY, ANNUALLY).
# Use MONTHLY with $80 USD (= 4 weeks x $20/week ceiling, stricter than 4.33 weeks = $86.67)
# and alert at 50% ($40), 80% ($64), and 100% ($80) forecasted spend plus 100% actual spend.
resource "aws_budgets_budget" "weekly_ceiling" {
  name         = "nse-weekly-cost-ceiling"
  budget_type  = "COST"
  limit_amount = "80"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 50
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.alert_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.alert_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.alert_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }

  tags = {
    Name = "nse-weekly-cost-ceiling"
  }
}
