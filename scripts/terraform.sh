#!/usr/bin/env bash
# Run Terraform from its pinned official image, so nothing needs installing: same version locally and in CI.
#
#   scripts/terraform.sh <root> <terraform args...>
#   scripts/terraform.sh bootstrap plan -out=tfplan
#   scripts/terraform.sh envs/dev plan -out=tfplan          # AWS_PROFILE defaults to statcast-admin
#
# <root> is a folder under infra/terraform. AWS credentials come from your AWS CLI config (~/.aws, mounted
# read-only) and AWS_PROFILE; SSO profiles work after `aws sso login`. No key is ever passed on the command line.
set -euo pipefail

TERRAFORM_IMAGE="hashicorp/terraform:1.17.3"
[[ $# -ge 2 ]] || { echo "usage: $0 <root under infra/terraform> <terraform args...>" >&2; exit 2; }
root="$1"; shift
repo="$(cd "$(dirname "$0")/.." && pwd)"
[[ -d "$repo/infra/terraform/$root" ]] || { echo "no such root: infra/terraform/$root" >&2; exit 2; }

host() { if command -v cygpath >/dev/null; then cygpath -w "$1"; else echo "$1"; fi; }  # Git Bash on Windows
tty=(); [[ -t 0 && -t 1 ]] && tty=(-it)

MSYS_NO_PATHCONV=1 exec docker run --rm "${tty[@]}" \
  -v "$(host "$repo"):/repo" -w "/repo/infra/terraform/$root" \
  -v "$(host "$HOME/.aws"):/root/.aws:ro" \
  -e AWS_PROFILE="${AWS_PROFILE:-statcast-admin}" -e TF_IN_AUTOMATION=1 -e TF_VAR_budget_email \
  -e TF_PLUGIN_CACHE_DIR=/repo/infra/terraform/.terraform-plugin-cache \
  "$TERRAFORM_IMAGE" "$@"
