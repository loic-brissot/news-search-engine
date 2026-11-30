"""Unit tests for Terraform networking, compute, IAM, secrets, ECR, alerting, and budget."""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
INFRA_DEV_DIR = REPO_ROOT / "infra" / "envs" / "dev"


def _read_all_tf() -> str:
    return "\n".join(p.read_text(encoding="utf-8") for p in sorted(INFRA_DEV_DIR.glob("*.tf")))


def test_security_group_allows_only_cloudfront_origin_ingress() -> None:
    network_tf = (INFRA_DEV_DIR / "network.tf").read_text(encoding="utf-8")
    assert 'resource "aws_security_group" "node"' in network_tf
    assert 'data "aws_ec2_managed_prefix_list" "cloudfront_origin_facing"' in network_tf
    assert 'name = "com.amazonaws.global.cloudfront.origin-facing"' in network_tf
    assert 'resource "aws_vpc_security_group_ingress_rule" "node_cloudfront_origin"' in network_tf
    assert (
        "prefix_list_id    = data.aws_ec2_managed_prefix_list.cloudfront_origin_facing.id"
        in network_tf
    )
    assert "from_port         = 8000" in network_tf
    assert "to_port           = 8000" in network_tf
    # No SSH (22) or 0.0.0.0/0 ingress rules anywhere in network.tf.
    assert "from_port         = 22" not in network_tf
    assert re.search(r"^\s*ingress\s*\{", network_tf, re.MULTILINE) is None
    assert re.search(r"^\s*ingress\s*=", network_tf, re.MULTILINE) is None


def test_no_expensive_always_on_resources_outside_cost_model() -> None:
    all_tf = _read_all_tf()
    forbidden_resources = (
        "aws_nat_gateway",
        "aws_lb",
        "aws_alb",
        "aws_db_instance",
        "aws_rds_cluster",
        "aws_vpc_endpoint",
        "aws_eip",
    )
    for res_type in forbidden_resources:
        assert f'resource "{res_type}"' not in all_tf, (
            f"Forbidden resource outside §8 cost model found: {res_type}"
        )


def test_compute_tf_enforces_imds_ebs_and_no_ssh() -> None:
    compute_tf = (INFRA_DEV_DIR / "compute.tf").read_text(encoding="utf-8")
    assert "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64" in compute_tf
    assert 'instance_type               = "t4g.medium"' in compute_tf
    assert "key_name" not in compute_tf
    assert "associate_public_ip_address = true" in compute_tf
    assert 'http_endpoint               = "enabled"' in compute_tf
    assert 'http_tokens                 = "required"' in compute_tf
    assert "http_put_response_hop_limit = 2" in compute_tf
    assert 'volume_type           = "gp3"' in compute_tf
    assert "volume_size           = 40" in compute_tf
    assert "encrypted             = true" in compute_tf
    assert "amazon-ssm-agent" in compute_tf
    assert "docker compose" in compute_tf


def test_iam_tf_scopes_instance_role_to_project_resources() -> None:
    iam_tf = (INFRA_DEV_DIR / "iam.tf").read_text(encoding="utf-8")
    assert 'path                 = "/apps/news-search-engine/"' in iam_tf
    assert 'path = "/apps/news-search-engine/"' in iam_tf
    assert "NewsSearchEngineBoundary" in iam_tf
    assert 'identifiers = ["ec2.amazonaws.com"]' in iam_tf
    assert "AmazonSSMManagedInstanceCore" in iam_tf
    assert "aws_s3_bucket.this" in iam_tf
    assert "aws_sqs_queue.main" in iam_tf
    assert "aws_sqs_queue.dlq" in iam_tf
    assert "var.glue_database_name" in iam_tf
    assert "aws_ecr_repository.app.arn" in iam_tf
    assert ":parameter/nse/*" in iam_tf
    assert "aws_cloudwatch_log_group.services" in iam_tf
    assert 'variable = "cloudwatch:namespace"' in iam_tf
    assert 'values   = ["NewsSearchEngine"]' in iam_tf


def test_secrets_tf_and_outputs_do_not_expose_secret_values() -> None:
    secrets_tf = (INFRA_DEV_DIR / "secrets.tf").read_text(encoding="utf-8")
    outputs_tf = (INFRA_DEV_DIR / "outputs.tf").read_text(encoding="utf-8")

    for param_name in (
        "/nse/postgres_password",
        "/nse/ui_basic_auth_username",
        "/nse/ui_basic_auth_password",
        "/nse/origin_verify_secret",
    ):
        assert f'name        = "{param_name}"' in secrets_tf
    assert secrets_tf.count('type        = "SecureString"') == 4
    assert "special = false" in secrets_tf

    assert "random_password." not in outputs_tf
    assert ".value" not in outputs_tf
    assert "aws_ssm_parameter.postgres_password.name" in outputs_tf
    assert "aws_ssm_parameter.ui_basic_auth_username.name" in outputs_tf
    assert "aws_ssm_parameter.ui_basic_auth_password.name" in outputs_tf
    assert "aws_ssm_parameter.origin_verify_secret.name" in outputs_tf
    assert "ignore_changes = [value]" in secrets_tf
    assert 'output "cloudfront_domain_name"' in outputs_tf
    assert 'output "public_base_url"' in outputs_tf


def test_cloudfront_tf_configures_https_dynamic_forwarding_and_origin_header() -> None:
    cloudfront_tf = (INFRA_DEV_DIR / "cloudfront.tf").read_text(encoding="utf-8")
    assert 'resource "aws_cloudfront_distribution" "public"' in cloudfront_tf
    assert 'origin_protocol_policy = "http-only"' in cloudfront_tf
    assert "http_port              = 8000" in cloudfront_tf
    assert 'name  = "X-Origin-Verify"' in cloudfront_tf
    assert "value = random_password.origin_verify_secret.result" in cloudfront_tf
    assert 'viewer_protocol_policy = "redirect-to-https"' in cloudfront_tf
    assert 'path_pattern           = "/v1/*"' in cloudfront_tf
    assert 'path_pattern           = "/healthz"' in cloudfront_tf
    assert 'name = "Managed-CachingDisabled"' in cloudfront_tf
    assert 'name = "Managed-AllViewer"' in cloudfront_tf
    assert "cloudfront_default_certificate = true" in cloudfront_tf


def test_ecr_alerting_and_budget_configurations() -> None:
    ecr_tf = (INFRA_DEV_DIR / "ecr.tf").read_text(encoding="utf-8")
    alerting_tf = (INFRA_DEV_DIR / "alerting.tf").read_text(encoding="utf-8")
    budget_tf = (INFRA_DEV_DIR / "budget.tf").read_text(encoding="utf-8")

    assert 'name                 = "news-search-engine"' in ecr_tf
    assert "scan_on_push = true" in ecr_tf
    assert "countNumber = 10" in ecr_tf

    assert "retention_in_days = 14" in alerting_tf
    assert 'resource "aws_sns_topic" "alerts"' in alerting_tf
    assert "endpoint  = var.alert_email" in alerting_tf
    assert 'metric_name         = "StatusCheckFailed_System"' in alerting_tf
    assert ":ec2:recover" in alerting_tf

    for alarm_name in (
        "nse-ec2-auto-recovery",
        "nse-dlq-not-empty",
        "nse-ingestion-stopped",
        "nse-lake-behind",
        "nse-recon-divergence",
        "nse-api-5xx-rate",
    ):
        assert f'alarm_name          = "{alarm_name}"' in alerting_tf
    assert alerting_tf.count('resource "aws_cloudwatch_metric_alarm"') == 6
    assert alerting_tf.count("aws_sns_topic.alerts.arn") >= 12
    assert 'output "alarm_names"' in (INFRA_DEV_DIR / "outputs.tf").read_text(encoding="utf-8")

    assert 'resource "aws_budgets_budget" "weekly_ceiling"' in budget_tf
    for threshold in (50, 80, 100):
        assert f"threshold                  = {threshold}" in budget_tf
    assert "subscriber_email_addresses = [var.alert_email]" in budget_tf
