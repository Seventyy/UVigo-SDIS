#!/usr/bin/env bash
# Deploys an image tag to the EC2 instances through SSM Run Command: runs /opt/v2x/deploy.sh <tag> (installed by
# the EC2 user data) on every running instance with the matching Role tag. CI uses this script after pushing the
# images; you can run it by hand from your laptop with a live Learner Lab session.
#
#   bash infra/scripts/deploy.sh <image tag> [all|service|rsu]
#
# Role=v2x-service is the V2X-SERVICE instance; Role=rsu matches both RSU instances (rsu-1 and rsu-2).
set -euo pipefail
export AWS_PAGER="" MSYS_NO_PATHCONV=1          # Git Bash on Windows: do not rewrite arguments that look like paths
export AWS_DEFAULT_REGION="${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}"
TAG="${1:?usage: deploy.sh <image tag> [all|service|rsu]}"
WHAT="${2:-all}"
aws() { command aws "$@" | tr -d '\r'; }       # aws.exe on Windows may end lines with \r

deploy_role() {
  local role="$1" ids cmd id status deadline rc=0
  ids="$(aws ec2 describe-instances --filters "Name=tag:Role,Values=$role" Name=instance-state-name,Values=running \
         --query 'Reservations[].Instances[].InstanceId' --output text)"
  if [ -z "$ids" ] || [ "$ids" = "None" ]; then
    echo "ERROR: no running instance with tag Role=$role (lab stopped? run python infra/aws/bootstrap.py)" >&2
    return 1
  fi
  echo "==> Role=$role: deploying tag $TAG to $ids"
  params="{\"commands\":[\"test -x /opt/v2x/deploy.sh || { echo 'user data not finished yet: wait 2 min'; exit 1; }\",\"/opt/v2x/deploy.sh $TAG\"]}"
  # shellcheck disable=SC2086  # $ids is a list of instance ids, split on purpose
  cmd="$(aws ssm send-command --document-name AWS-RunShellScript --instance-ids $ids --comment "v2x deploy $TAG" \
         --parameters "$params" --query Command.CommandId --output text)"
  for id in $ids; do
    deadline=$((SECONDS + 300)); status=Pending
    while [ $SECONDS -lt $deadline ]; do
      sleep 5
      status="$(aws ssm get-command-invocation --command-id "$cmd" --instance-id "$id" --query Status --output text 2>/dev/null || echo Pending)"
      case "$status" in Pending|InProgress|Delayed) ;; *) break ;; esac
    done
    aws ssm get-command-invocation --command-id "$cmd" --instance-id "$id" --query StandardOutputContent --output text 2>/dev/null | tail -n 5 || true
    if [ "$status" = "Success" ]; then
      echo "    $id: Success"
    else
      echo "    $id: $status" >&2
      aws ssm get-command-invocation --command-id "$cmd" --instance-id "$id" --query StandardErrorContent --output text 2>/dev/null | tail -n 15 >&2 || true
      rc=1
    fi
  done
  return $rc
}

rc=0
case "$WHAT" in
  all) deploy_role v2x-service || rc=1; deploy_role rsu || rc=1 ;;
  service) deploy_role v2x-service || rc=1 ;;
  rsu) deploy_role rsu || rc=1 ;;
  *) echo "second argument must be all, service or rsu" >&2; exit 2 ;;
esac
exit $rc
