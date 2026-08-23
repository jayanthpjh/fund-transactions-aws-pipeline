#!/usr/bin/env bash
set -uo pipefail

# =============================================================================
# setup_monitoring.sh — Phase 7, sub-phased
#
# Uses EventBridge (not CloudWatch metric alarms) for job failure detection.
# Reason: Glue's glue.driver.* CloudWatch metrics only exist if a job was
# created with --enable-metrics — ours weren't, so metric-based alarms would
# silently never fire. EventBridge reacts to Glue's built-in "Job State
# Change" events instead, which exist for every job regardless of that flag,
# and it notifies within seconds rather than waiting on a metric period.
# =============================================================================

REGION="us-east-2"
SNS_TOPIC_ARN="${SNS_TOPIC_ARN:?Set SNS_TOPIC_ARN env var to your topic ARN first}"
JOBS=("layer1_ingest" "layer2_transform" "layer3_load_redshift")

echo "=== 7.1: Confirm SNS topic policy allows EventBridge to publish ==="
aws sns set-topic-attributes \
  --topic-arn "$SNS_TOPIC_ARN" \
  --attribute-name Policy \
  --attribute-value "{
    \"Version\": \"2012-10-17\",
    \"Statement\": [{
      \"Sid\": \"AllowEventBridgePublish\",
      \"Effect\": \"Allow\",
      \"Principal\": {\"Service\": \"events.amazonaws.com\"},
      \"Action\": \"sns:Publish\",
      \"Resource\": \"$SNS_TOPIC_ARN\"
    }]
  }"
echo "  SNS policy updated to allow EventBridge."

echo "=== 7.2/7.3: EventBridge rule -> matches FAILED/TIMEOUT/STOPPED for all 3 jobs ==="
JOB_LIST=$(printf '"%s",' "${JOBS[@]}")
JOB_LIST="[${JOB_LIST%,}]"

aws events put-rule \
  --name "fund-trades-glue-job-failure" \
  --event-pattern "{
    \"source\": [\"aws.glue\"],
    \"detail-type\": [\"Glue Job State Change\"],
    \"detail\": {
      \"jobName\": ${JOB_LIST},
      \"state\": [\"FAILED\", \"TIMEOUT\", \"STOPPED\"]
    }
  }" \
  --state ENABLED \
  --region "$REGION"

aws events put-targets \
  --rule "fund-trades-glue-job-failure" \
  --targets "Id"="1","Arn"="$SNS_TOPIC_ARN" \
  --region "$REGION"

echo "  EventBridge rule created and targeted at SNS topic."

echo "=== Verify with: ==="
echo "aws events describe-rule --name fund-trades-glue-job-failure"
echo "aws events list-targets-by-rule --rule fund-trades-glue-job-failure"
