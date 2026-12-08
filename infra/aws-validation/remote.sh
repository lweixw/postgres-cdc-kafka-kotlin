#!/usr/bin/env bash
# Runs a command on the harness instance through SSM Run Command and prints its output, with account
# details redacted (endpoints, IPs, ARNs, account ids, RDS physical slot names), so it can be shared.
#   ./remote.sh harness check
#   RAW=1 ./remote.sh harness standby-slot   # unredacted, for terraform apply
set -euo pipefail
cd "$(dirname "$0")"
export AWS_REGION=${AWS_REGION:-$(terraform output -raw region)}
instance=$(terraform output -raw instance_id)
command="export PATH=/usr/local/bin:\$PATH; $(printf '%q ' "$@")"

id=$(aws ssm send-command --instance-ids "$instance" --document-name AWS-RunShellScript \
  --parameters "$(jq -n --arg c "$command" '{commands: [$c], executionTimeout: ["3600"]}')" \
  --query Command.CommandId --output text)

redact() {
  if [ "${RAW:-}" = 1 ]; then cat; return; fi
  sed -E -e 's/[a-z0-9.-]+\.rds\.amazonaws\.com/<db-host>/g' -e 's/arn:aws[a-z-]*:[^[:space:]"]*/<arn>/g' \
    -e 's/([0-9]{1,3}\.){3}[0-9]{1,3}/<ip>/g' -e 's/(^|[^0-9])[0-9]{12}([^0-9]|$)/\1<account>\2/g' \
    -e 's/rds_[a-z0-9_]+_db_[a-z0-9_]+/<rds-physical-slot>/g'
}

status=Pending
for _ in $(seq 1300); do # executionTimeout plus margin, 3s per poll
  status=$(aws ssm get-command-invocation --command-id "$id" --instance-id "$instance" \
    --query Status --output text 2>/dev/null || echo Pending)
  case $status in Pending | InProgress | Delayed) sleep 3 ;; *) break ;; esac
done
aws ssm get-command-invocation --command-id "$id" --instance-id "$instance" \
  --query StandardOutputContent --output text | redact
aws ssm get-command-invocation --command-id "$id" --instance-id "$instance" \
  --query StandardErrorContent --output text | redact >&2
[ "$status" = Success ] || { echo "remote command $status" >&2; exit 1; }
