#!/usr/bin/env bash
RUN_ID="jr_29a809fb15de939896d9e11094ba50c952b113b5d253640a90dee9e47ff68869"

echo "=== Full Caused by: chain ==="
aws logs get-log-events \
  --log-group-name /aws-glue/jobs/error \
  --log-stream-name "$RUN_ID" \
  --query "events[].message" --output text | grep -n "Caused by:"
