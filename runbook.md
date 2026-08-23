# Incident Log & Postmortem — Fund Transaction Data Platform

This is a real incident log from the actual build session, not a seeded
scenario. Every entry below reflects a genuine error encountered while
standing up this pipeline on AWS, with the actual root cause and fix applied
at the time. Kept in chronological order because the *progression* of bug
types — infrastructure → data correctness → automation/observability — is
itself part of the story.

---

## Incident 1 — Redshift node type unavailable
**When:** during initial cluster provisioning
**Symptom:** `InvalidParameterValue: Invalid node type: dc2.large`
**Root cause:** `dc2.large` is a previous-generation node type no longer
orderable for new clusters in this account/region — AWS has been steering
new clusters toward the `ra3` family or Redshift Serverless.
**Fix:** Switched to `ra3.xlplus` with `--cluster-type single-node`.
**Follow-up learned:** node-type availability should be checked with
`describe-orderable-cluster-options` *before* writing a `create-cluster`
command, not discovered by trial and error.

## Incident 2 — Single-node vs multi-node parameter conflict
**Symptom:** `Number of nodes for cluster type multi-node must be greater
than or equal to 2.`
**Root cause:** `--cluster-type single-node` and `--number-of-nodes` are
mutually exclusive; including both defaults the call to `multi-node`.
**Fix:** Dropped `--number-of-nodes` entirely when using
`--cluster-type single-node`.

## Incident 3 — Ambiguous column reference in data quality checks
**When:** first run of `layer2_transform`
**Symptom:** `AnalysisException: Reference 'nav' is ambiguous, could be:
nav, nav.`
**Root cause:** The data quality reconciliation check re-joined the already-
enriched DataFrame against `fund_reference` a second time, producing two
`nav` columns.
**Fix:** Removed the redundant join in `validate()` — the DataFrame passed
in was already enriched, so the existing `nav` column was reused directly.

## Incident 4 — Data quality thresholds too blunt for real data
**When:** 2026-08-02, 04:40:01 UTC
**Symptom:** `ValueError: Data quality checks failed: Null values found in
required columns: {'shares': 67, ...}; 41 trades reference an unknown
fund_id`
**Root cause:** `enforce()` originally failed the entire batch on *any*
count above zero for null/orphaned rows — but a small, expected rate of
source imperfection (67 of ~14,110 rows, ~0.5%) is normal, not a platform
failure.
**Fix:** Redesigned into a **quarantine pattern**: bad rows are tagged with
a reject reason, written to a separate `trades_rejected/` path, and excluded
from the clean load — `enforce()` now checks *rates* against a threshold
(2%) rather than raw counts, and still hard-fails on genuine anomalies
(e.g., any duplicate `trade_id` surviving dedup, which should never happen).
**Impact:** None reached Redshift — caught before the load stage.

## Incident 5 — VPC ID used where a subnet ID was required
**Symptom:** `Subnet Not Found: The subnet ID 'vpc-05c6e54a4a4c51806' does
not exist`
**Root cause:** The Glue JDBC connection's `SubnetId` field was populated
with the VPC ID by mistake during initial connection setup — an easy
mix-up since both identifiers look superficially similar.
**Fix:** Retrieved the actual subnet ID via
`describe-cluster-subnet-groups` and updated the connection.

## Incident 6 — Missing S3 Gateway VPC Endpoint
**Symptom:** `VPC S3 endpoint validation failed ... Could not find S3
endpoint or NAT gateway for subnetId`
**Root cause:** Glue jobs using a VPC-attached JDBC connection run their
driver/executors inside that VPC — which had no route to S3 at all.
**Fix:** Created a (free) S3 Gateway VPC Endpoint attached to the subnet's
route table.

## Incident 7 — `fromDF` called on the wrong object
**Symptom:** `AttributeError: 'DynamicFrameReader' object has no attribute
'fromDF'`
**Root cause:** `fromDF` is a classmethod on `DynamicFrame`, not a method of
`glueContext.create_dynamic_frame` (which is only for reading from
S3/Catalog/JDBC sources).
**Fix:** Imported `DynamicFrame` directly and called
`DynamicFrame.fromDF(df, glueContext, "curated_df")`.

## Incident 8 — `RedshiftCopyRole` referenced but never created
**Symptom:** COPY silently never reached S3 or produced load errors;
`stl_load_errors` and `svl_s3log` both empty.
**Root cause:** The cluster's attached IAM role ARN
(`arn:aws:iam::...:role/RedshiftCopyRole`) pointed at a role that was never
actually created — Redshift reported it as "in-sync" regardless, since that
status reflects the *attachment record*, not whether the underlying role
exists.
**Fix:** Created the role with the correct trust policy
(`redshift.amazonaws.com`), attached `AmazonS3ReadOnlyAccess`, and
re-attached it to the cluster.
**Detection note:** this was the hardest bug to isolate, since every
symptom looked identical to a permissions problem *with* a role attached —
confirming the role's actual existence (not just its attachment) was the
key diagnostic step.

## Incident 9 — Column order mismatch masked by `SELECT *`
**Symptom:** `RedshiftException: ERROR: INSERT has more expressions than
target columns`
**Root cause:** The transform's join (`trades.join(fund_ref, on="fund_id")`)
placed `fund_id` first in the DataFrame's column order, which no longer
matched the Redshift DDL's `trade_id`-first order. The merge SQL's
`INSERT ... SELECT *` depended on both tables having identical column
order/count, silently.
**Fix:** Two changes — (1) explicit `.select(...)` reorder in Job 3 to match
the DDL exactly, and (2) rewrote the merge SQL to use explicit column lists
instead of `SELECT *`, so this class of bug can't recur even if order drifts
again in the future.

## Incident 10 — Silent Decimal precision widening nulling a column
**Symptom:** `position_value` was `NULL` for every row, with no load errors
anywhere in the chain.
**Root cause:** `shares (Decimal 18,4) × nav (Decimal 10,4)` produces a
Spark-widened result type (roughly `Decimal 29,8`) to avoid precision loss
during multiplication. `F.round(...)` only rounds the *value*, not the
*declared type* — so the wide type reached Parquet, then mismatched the
target `DECIMAL(18,2)` column and nulled silently rather than erroring.
**Fix:** Explicit `.cast(DecimalType(18, 2))` immediately after computing
`position_value`, so the written type exactly matches the target schema.

## Incident 11 — Orchestration wrapper misreported success as failure
**When:** 2026-08-02, 11:30:58
**Symptom:** Log showed `layer1_ingest finished with state: SUCCEEDED`
immediately followed by `STOPPING: layer1_ingest did not succeed
(state=... SUCCEEDED)`.
**Root cause:** The wrapper's `log()` helper wrote to stdout via `tee`, and
`run_and_wait()`'s result was captured via `result=$(run_and_wait "$job")` —
bash command substitution captures *everything* a function prints to
stdout, not just the final `echo`. The captured `$result` was a multi-line
blob containing every log line, not just the word `SUCCEEDED`, so the
equality check failed even though the job genuinely succeeded.
**Fix:** Redirected `log()` to stderr (`>&2`) so it still prints to the
terminal and log file, but no longer pollutes anything captured via
command substitution.
**Verified fix:** confirmed with a local mock-`aws` test harness before
re-running against real infrastructure, then confirmed live at 11:40:05–
11:42:29, full pipeline run (resume from paused → fresh reprocess of
~14,110 rows → pause) completing in 584 seconds end to end.

## Validation 12 — Monitoring path tested, not just configured
**When:** 2026-08-02, ~11:52:00
**What was tested:** deliberately pointed `layer2_transform` at a
nonexistent S3 path to force a real failure, then traced the alert through
CloudWatch's own metrics (`AWS/Events Invocations`, `FailedInvocations`,
`AWS/SNS NumberOfNotificationsFailed`) rather than just trusting the alarm
configuration looked correct.
**Result:** Rule invoked once, zero failed invocations, zero failed SNS
deliveries, notification received and confirmed.
**Why this matters:** an alerting path that has never actually fired is
unverified — this incident exists specifically to record that the chain was
tested end-to-end, not just deployed.

---

## Lessons learned (cross-cutting, not tied to one incident)

- **`SELECT *` is fragile wherever schemas can drift independently** —
  Incident 9 happened specifically because two tables that were *supposed*
  to stay identical didn't, and nothing enforced that. Explicit column lists
  cost a few more lines and remove an entire class of silent bug.
- **"In-sync" and "attached" are not the same as "exists and works"** —
  Incident 8's cluster reported its IAM role attachment as healthy even
  though the role itself was never created. Attachment status should never
  be trusted as proof the underlying resource is real.
- **Silent nulling is more dangerous than a hard error** — Incidents 8 and
  10 both failed *quietly* (empty error tables, a null column) rather than
  loudly, which took significantly longer to diagnose than the incidents
  that threw a clear exception. Worth specifically testing for "did the
  right data arrive," not just "did the job report success."
- **A monitoring/orchestration bug can be worse than the thing it's
  monitoring** — Incident 11 meant a *successful* pipeline run was reported
  as a failure. An alerting system that lies is arguably more dangerous than
  no alerting at all, since it actively erodes trust in every future signal.
- **Test the alerting path, don't just deploy it** — Validation 12 exists
  because a configured-but-never-fired alarm is unverified. The only way to
  know an alert will reach someone is to make it fire once, on purpose.

## Follow-up actions for a future iteration
- Add a pre-ingestion checksum/hash comparison to detect full-file resends
  earlier than the transform stage's duplicate-`trade_id` check.
- Add a schema-diff check between the transform job's output DataFrame and
  the target Redshift DDL as an explicit CI/pre-deploy step, so Incident 9's
  class of bug is caught before a job even runs, not after.
- Model `fund_reference` as a proper Type 2 slowly changing dimension
  (tracking NAV history) rather than an always-current lookup.
- Add a duration-anomaly signal once there's enough historical run data to
  set a meaningful baseline threshold (deferred from Phase 7 since one run's
  duration isn't enough data to calibrate against).
