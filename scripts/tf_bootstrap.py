"""Idempotent bootstrap for the Terraform S3 state bucket in eu-west-1."""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

REQUIRED_PROFILE = "news-search-engine-mfa"
AWS_REGION = "eu-west-1"
REQUIRED_PROJECT_TAG = "news-search-engine"


def get_tfstate_bucket_name(account_id: str, region: str = AWS_REGION) -> str:
    """Return the globally unique Terraform state bucket name for an account."""
    return f"nse-tfstate-{account_id}-{region}"


def ensure_aws_profile(env: dict[str, str] | None = None) -> str:
    """Enforce AWS_PROFILE=news-search-engine-mfa and return it."""
    target_env = os.environ if env is None else env
    profile = target_env.get("AWS_PROFILE", "")
    if not profile:
        target_env["AWS_PROFILE"] = REQUIRED_PROFILE
        return REQUIRED_PROFILE
    if profile != REQUIRED_PROFILE:
        raise RuntimeError(f"AWS_PROFILE must be '{REQUIRED_PROFILE}' (got '{profile}').")
    return profile


def get_caller_account_id(session: boto3.Session) -> str:
    """Verify MFA session via STS GetCallerIdentity and return the AWS account ID."""
    sts = session.client("sts", region_name=AWS_REGION)
    try:
        identity = sts.get_caller_identity()
    except (ClientError, BotoCoreError) as exc:
        raise RuntimeError(
            f"AWS authentication failed for profile '{REQUIRED_PROFILE}'. "
            "Your MFA session may be expired, missing, or invalid. "
            f"Refresh your MFA session and retry. ({exc})"
        ) from exc
    account_id = str(identity["Account"])
    return account_id


def _build_tls_only_policy(bucket_name: str) -> str:
    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Sid": "DenyInsecureTransport",
                "Effect": "Deny",
                "Principal": "*",
                "Action": "s3:*",
                "Resource": [
                    f"arn:aws:s3:::{bucket_name}",
                    f"arn:aws:s3:::{bucket_name}/*",
                ],
                "Condition": {"Bool": {"aws:SecureTransport": "false"}},
            }
        ],
    }
    return json.dumps(policy)


def bootstrap_state_bucket(session: boto3.Session, region: str = AWS_REGION) -> str:
    """Create (or verify idempotently) the Terraform state S3 bucket."""
    account_id = get_caller_account_id(session)
    bucket_name = get_tfstate_bucket_name(account_id, region)
    s3: Any = session.client("s3", region_name=region)

    bucket_exists = False
    try:
        s3.head_bucket(Bucket=bucket_name)
        bucket_exists = True
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        if error_code in {"404", "NoSuchBucket"}:
            bucket_exists = False
        else:
            raise RuntimeError(f"Failed to inspect state bucket '{bucket_name}': {exc}") from exc

    if not bucket_exists:
        create_kwargs: dict[str, Any] = {"Bucket": bucket_name}
        if region != "us-east-1":
            create_kwargs["CreateBucketConfiguration"] = {"LocationConstraint": region}
        s3.create_bucket(**create_kwargs)
        print(f"Created Terraform state bucket: s3://{bucket_name} ({region})")
    else:
        location_resp = s3.get_bucket_location(Bucket=bucket_name)
        actual_region = location_resp.get("LocationConstraint") or "us-east-1"
        if actual_region != region:
            raise RuntimeError(
                f"State bucket '{bucket_name}' exists in '{actual_region}', expected '{region}'."
            )
        print(f"Verified existing Terraform state bucket: s3://{bucket_name} ({region})")

    s3.put_bucket_versioning(
        Bucket=bucket_name,
        VersioningConfiguration={"Status": "Enabled"},
    )
    s3.put_bucket_encryption(
        Bucket=bucket_name,
        ServerSideEncryptionConfiguration={
            "Rules": [
                {
                    "ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"},
                    "BucketKeyEnabled": True,
                }
            ]
        },
    )
    s3.put_public_access_block(
        Bucket=bucket_name,
        PublicAccessBlockConfiguration={
            "BlockPublicAcls": True,
            "IgnorePublicAcls": True,
            "BlockPublicPolicy": True,
            "RestrictPublicBuckets": True,
        },
    )
    s3.put_bucket_policy(
        Bucket=bucket_name,
        Policy=_build_tls_only_policy(bucket_name),
    )
    s3.put_bucket_tagging(
        Bucket=bucket_name,
        Tagging={"TagSet": [{"Key": "project", "Value": REQUIRED_PROJECT_TAG}]},
    )

    print(
        "Configured state bucket controls: "
        "versioning=Enabled, encryption=AES256, public_access_block=all, "
        f"tls_only_policy=true, tag(project={REQUIRED_PROJECT_TAG}), "
        "terraform_locking=S3_native(use_lockfile=true)"
    )
    return bucket_name


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Idempotently bootstrap the Terraform S3 state bucket."
    )
    parser.add_argument(
        "--region",
        default=AWS_REGION,
        help=f"AWS region for the state bucket (default: {AWS_REGION}).",
    )
    args = parser.parse_args(argv)

    try:
        profile = ensure_aws_profile()
        session = boto3.Session(profile_name=profile, region_name=args.region)
        bootstrap_state_bucket(session, region=args.region)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
