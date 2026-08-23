# Fund Transactions AWS Pipeline — Build Diary & Incident Log

Companion project to [`fund-data-platform`](https://github.com/jayanthpjh/fund-data-platform): where that repo is
the finished, phased build, this one is the **incident log kept while building it** — every real error hit while
standing the AWS Glue → Redshift pipeline up from scratch, the actual root cause, and the fix applied at the time.

The pipeline itself: three chained AWS Glue (PySpark) jobs process daily fund trade CSVs into Redshift.

```
S3 raw CSV ──▶ layer1_ingest.py ──▶ curated Parquet (S3) ──▶ layer2_transform.py
                (bookmarked read,                              (join against fund_reference,
                 append to curated)                             data-quality quarantine pattern)
                                                                          │
                                                                          ▼
                                                              layer3_load_redshift.py
                                                          (explicit column reorder to match DDL,
                                                           JDBC load into staging.fund_trades_staging)
```

`orchestrate_pipeline.sh` wraps all three jobs: resumes the Redshift cluster if paused, runs the jobs in order,
and *always* re-pauses the cluster afterward via an exit trap — success or failure — so a bad run never leaves it
billing overnight. `setup_monitoring.sh` wires EventBridge (not CloudWatch metric alarms — the jobs weren't created
with `--enable-metrics`, so metric-based alarms would silently never fire) to an SNS topic for job-failure alerts.

## Why this repo exists

Most portfolios show the finished pipeline. This one shows the eleven real bugs it took to get there, in the order
they happened — because the *progression* (infrastructure → data correctness → automation/observability) is itself
part of the story, and because "how you debug" is a more honest signal of engineering ability than "does the demo
run." Full write-up: **[`runbook.md`](runbook.md)**.

A sample of what's in there:
- A Redshift node type (`dc2.large`) that silently stopped being orderable for new clusters, discovered only by
  trial and error.
- A data-quality check that failed the *entire batch* on any single bad row, redesigned into a **quarantine
  pattern** — bad rows tagged and routed to `trades_rejected/`, `enforce()` checking rates against a 2% threshold
  instead of raw counts.
- An IAM role that Redshift reported as healthily "attached" even though the role itself had never actually been
  created — the hardest bug in the log to isolate, since every symptom looked identical to a normal permissions
  issue.
- A silent `Decimal` precision-widening bug that nulled a column with zero errors anywhere in the chain (Spark
  widens `Decimal(18,4) × Decimal(10,4)` to avoid precision loss; the write then silently truncated against the
  narrower target column instead of raising).
- An orchestration wrapper that reported a **successful** run as a failure, traced to `bash`'s command substitution
  capturing every `log()` line instead of just the final status — fixed by redirecting logging to stderr.
- A monitoring path that was *tested*, not just configured: deliberately pointed a job at a nonexistent S3 path to
  force a real failure and confirmed the alert actually fired end-to-end, rather than trusting the alarm config
  looked right.

## Repo contents

- [`runbook.md`](runbook.md) — the full incident log (11 incidents + 1 monitoring validation), plus cross-cutting
  lessons learned and follow-up actions for a future iteration.
- `glue_jobs/` — the three Glue jobs (`layer1_ingest.py`, `layer2_transform.py`, `layer3_load_redshift.py`), the
  data-quality module (`dq/validation_rules.py`), and the orchestration/monitoring shell scripts.
- `infra/` — IAM trust policies for the Glue and Redshift service roles.
- `data/sample/` — sample daily trade CSVs and the fund reference table used to develop and test against.

## Stack

AWS Glue (PySpark) · Amazon Redshift · Amazon S3 · IAM · EventBridge · SNS · bash
