#!/usr/bin/env bash
set -uo pipefail

# macOS-compatible date math (BSD date, not GNU date)
START_TIME=$(date -u -v-30M +%Y-%m-%dT%H:%M:%S)
END_TIME=$(date -u +%Y-%m-%dT%H:%M:%S)

echo "=== Did the EventBridge rule actually fire? (Invocations) ==="
aws cloudwatch get-metric-statistics \
  --namespace AWS/Events \
  --metric-name Invocations \
  --dimensions Name=RuleName,Value=fund-trades-glue-job-failure \
  --start-time "$START_TIME" --end-time "$END_TIME" \
  --period 300 --statistics Sum \
  --region us-east-2

echo ""
echo "=== Did the rule match but fail to actually invoke the target? (FailedInvocations) ==="
aws cloudwatch get-metric-statistics \
  --namespace AWS/Events \
  --metric-name FailedInvocations \
  --dimensions Name=RuleName,Value=fund-trades-glue-job-failure \
  --start-time "$START_TIME" --end-time "$END_TIME" \
  --period 300 --statistics Sum \
  --region us-east-2

echo ""
echo "=== Did SNS receive a publish but fail to deliver it? ==="
aws cloudwatch get-metric-statistics \
  --namespace AWS/SNS \
  --metric-name NumberOfNotificationsFailed \
  --dimensions Name=TopicName,Value=fund-platform-alerts \
  --start-time "$START_TIME" --end-time "$END_TIME" \
  --period 300 --statistics Sum \
  --region us-east-2
