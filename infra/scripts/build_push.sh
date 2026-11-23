#!/usr/bin/env bash
# Builds both images and pushes them to ECR from your laptop (the manual alternative to CI). Then deploy with
#   bash infra/scripts/deploy.sh <tag>
#
#   bash infra/scripts/build_push.sh [tag]        # default tag: manual-<short commit sha>
#
# Images are built for linux/amd64 (the t3 instances), also on an Apple Silicon Mac.
set -euo pipefail
export AWS_PAGER="" MSYS_NO_PATHCONV=1
export AWS_DEFAULT_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
TAG="${1:-manual-$(git rev-parse --short HEAD 2>/dev/null || date +%Y%m%d%H%M%S)}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text | tr -d '\r')"
REG="$ACCOUNT.dkr.ecr.$AWS_DEFAULT_REGION.amazonaws.com"
aws ecr get-login-password | docker login --username AWS --password-stdin "$REG"
for pair in "v2x-rsu:services/rsu/Dockerfile" "v2x-service:services/v2x-service/Dockerfile"; do
  repo="${pair%%:*}"; dockerfile="${pair#*:}"
  docker build --platform linux/amd64 -f "$dockerfile" -t "$REG/$repo:$TAG" .
  docker push "$REG/$repo:$TAG"
done
echo "pushed tag $TAG -> now run:  bash infra/scripts/deploy.sh $TAG"
