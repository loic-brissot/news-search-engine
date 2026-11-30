#!/usr/bin/env bash
set -euo pipefail

REQUIRED_PROFILE="news-search-engine-mfa"

if [[ -z "${AWS_PROFILE:-}" ]]; then
  export AWS_PROFILE="${REQUIRED_PROFILE}"
elif [[ "${AWS_PROFILE}" != "${REQUIRED_PROFILE}" ]]; then
  echo "ERROR: AWS_PROFILE must be '${REQUIRED_PROFILE}' (got '${AWS_PROFILE}')." >&2
  exit 1
fi

export AWS_PAGER=""

if ! output="$(aws sts get-caller-identity --output json </dev/null 2>&1)"; then
  echo "ERROR: AWS authentication failed for profile '${AWS_PROFILE}'." >&2
  echo "Your MFA session may be expired, missing, or invalid." >&2
  echo "Details: ${output}" >&2
  echo "Refresh your MFA session and verify with:" >&2
  echo "  AWS_PROFILE=${REQUIRED_PROFILE} aws sts get-caller-identity" >&2
  exit 1
fi
