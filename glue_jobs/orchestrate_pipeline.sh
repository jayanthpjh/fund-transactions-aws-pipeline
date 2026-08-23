#!/usr/bin/env bash
# =============================================================================
# orchestrate_pipeline.sh
#
# Cost-aware wrapper around the fund-trades pipeline:
#   1. Resumes the Redshift cluster if it's paused (skips if already available)
#   2. Runs layer1_ingest -> layer2_transform -> layer3_load_redshift in order
#   3. ALWAYS pauses the cluster afterward, success or failure (via trap),
#      so a failed run never leaves the cluster billing overnight by accident
#
# Usage:
#   ./orchestrate_pipeline.sh                 # normal run, pauses cluster after
#   ./orchestrate_pipeline.sh --no-pause      # for active debugging sessions
# =============================================================================
set -uo pipefail

# ---------- Configuration ----------
CLUSTER_ID="fund-platform-cluster"
JOBS=("layer1_ingest" "layer2_transform" "layer3_load_redshift")
POLL_INTERVAL=20
LOG_FILE="pipeline_run_$(date +%Y%m%d_%H%M%S).log"
NO_PAUSE=false
[[ "${1:-}" == "--no-pause" ]] && NO_PAUSE=true

# ---------- Logging helper ----------
# IMPORTANT: this must write to STDERR (>&2), not stdout. run_and_wait() below
# is captured via `result=$(run_and_wait "$job")`, and bash's command
# substitution grabs EVERYTHING a function prints to stdout — including every
# log() line, not just the final `echo "$state"`. Writing log() to stdout
# would silently corrupt $result into a multi-line blob instead of just the
# job's state, causing the SUCCEEDED/FAILED comparison to fail even on a
# genuinely successful run.
log() {
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" | tee -a "$LOG_FILE" >&2
}

# ---------- Cluster state helpers ----------
get_cluster_status() {
  aws redshift describe-clusters --cluster-identifier "$CLUSTER_ID" \
    --query "Clusters[0].ClusterStatus" --output text 2>/dev/null
}

resume_cluster_if_needed() {
  local status
  status=$(get_cluster_status)
  log "Current cluster status: $status"

  if [[ "$status" == "paused" ]]; then
    log "Cluster is paused — resuming..."
    aws redshift resume-cluster --cluster-identifier "$CLUSTER_ID" >/dev/null
    while true; do
      status=$(get_cluster_status)
      log "  waiting for cluster to become available (current: $status)"
      [[ "$status" == "available" ]] && break
      sleep "$POLL_INTERVAL"
    done
    log "Cluster is now available."
  elif [[ "$status" == "available" ]]; then
    log "Cluster already available — no resume needed."
  else
    log "Cluster in unexpected state '$status' — waiting for it to settle before proceeding."
    while true; do
      status=$(get_cluster_status)
      [[ "$status" == "available" || "$status" == "paused" ]] && break
      sleep "$POLL_INTERVAL"
    done
    resume_cluster_if_needed  # re-evaluate now that it's settled
  fi
}

pause_cluster() {
  if [[ "$NO_PAUSE" == "true" ]]; then
    log "NO_PAUSE flag set — leaving cluster running (remember to pause manually)."
    return
  fi
  log "Pausing cluster to stop hourly billing..."
  aws redshift pause-cluster --cluster-identifier "$CLUSTER_ID" >/dev/null 2>&1 \
    && log "Pause request sent." \
    || log "WARNING: pause-cluster call failed — check the cluster manually."
}

# ---------- Fresh-start cleanup ----------
# Without this, Glue job bookmarks on layer1_ingest would treat already-seen
# raw files as "already processed" on a second run, and layer2/layer3 would
# then have nothing new to work with. For a dev/demo pipeline re-run
# repeatedly, we want every run to genuinely reprocess from raw source data,
# not silently skip it — so bookmarks are reset and prior curated output is
# cleared before each run.
clean_previous_run() {
  log "Resetting job bookmark for layer1_ingest (so raw files are reprocessed)..."
  aws glue reset-job-bookmark --job-name layer1_ingest >/dev/null 2>&1 \
    && log "  bookmark reset." \
    || log "  WARNING: bookmark reset failed or job has no bookmark yet — continuing anyway."

  log "Clearing previous curated outputs (trades_v1/, trades_v2/, trades_rejected/)..."
  aws s3 rm s3://fund-data-platform-curated/trades_v1/ --recursive >/dev/null 2>&1 || true
  aws s3 rm s3://fund-data-platform-curated/trades_v2/ --recursive >/dev/null 2>&1 || true
  aws s3 rm s3://fund-data-platform-curated/trades_rejected/ --recursive >/dev/null 2>&1 || true
  log "  curated S3 prefixes cleared."

  log "NOTE: Redshift staging.fund_trades_staging is already TRUNCATEd inside"
  log "  layer3_load_redshift.py's preactions, so it's naturally fresh each run."
  log "  staging.fund_trades itself is upserted (delete-by-trade_id + insert),"
  log "  so re-running against the same source data is idempotent by design"
  log "  and does not need a manual truncate here."
}

# ---------- Ensure the cluster gets paused no matter how the script exits ----------
# This trap fires on normal exit, on error (set -e would trigger it too), and on
# Ctrl+C — so an interrupted or failed run still doesn't leave the cluster billing.
trap 'pause_cluster' EXIT

# ---------- Job runner ----------
run_and_wait() {
  local job_name="$1"
  log "Starting job: $job_name"
  local run_id
  run_id=$(aws glue start-job-run --job-name "$job_name" --query "JobRunId" --output text)
  log "  JobRunId: $run_id"

  while true; do
    state=$(aws glue get-job-run --job-name "$job_name" --run-id "$run_id" \
      --query "JobRun.JobRunState" --output text)
    case "$state" in
      SUCCEEDED|FAILED|STOPPED|TIMEOUT)
        log "  $job_name finished with state: $state"
        echo "$state"
        return
        ;;
      *)
        sleep "$POLL_INTERVAL"
        ;;
    esac
  done
}

# ---------- Main ----------
PIPELINE_START=$(date +%s)
log "=== Pipeline run starting ==="

resume_cluster_if_needed
clean_previous_run

PIPELINE_STATUS="SUCCEEDED"
for job in "${JOBS[@]}"; do
  result=$(run_and_wait "$job")
  if [[ "$result" != "SUCCEEDED" ]]; then
    log "STOPPING: $job did not succeed (state=$result)"
    PIPELINE_STATUS="FAILED at $job"
    break
  fi
done

PIPELINE_END=$(date +%s)
DURATION=$((PIPELINE_END - PIPELINE_START))

log "=== Pipeline run finished: $PIPELINE_STATUS ==="
log "=== Total wall-clock time (including cluster resume wait): ${DURATION}s ==="
log "=== Cluster will now be paused (unless --no-pause was set) via exit trap ==="

if [[ "$PIPELINE_STATUS" != "SUCCEEDED" ]]; then
  exit 1
fi
