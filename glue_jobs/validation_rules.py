from pyspark.sql import functions as F


def validate(df, fund_ref_df):
    """Run all data quality checks and return a results dict. Never raises."""
    results = {"row_count": df.count()}

    required_cols = ["trade_id", "account_id", "fund_id", "shares", "amount"]
    results["null_counts"] = (
        df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in required_cols])
        .collect()[0]
        .asDict()
    )

    orphaned = df.join(fund_ref_df, on="fund_id", how="left_anti")
    results["orphaned_fund_ids"] = orphaned.count()

    dup_count = df.groupBy("trade_id").count().filter(F.col("count") > 1).count()
    results["duplicate_trade_ids"] = dup_count

    # NOTE: `df` here is already enriched with `nav` from the join done in
    # layer2_transform.py — joining fund_ref_df again would duplicate the
    # `nav` column and make F.col("nav") ambiguous. Only rows with a non-null
    # nav (i.e., not orphaned) are reconciled.
    recon = (
        df.filter(F.col("nav").isNotNull())
        .withColumn("expected_amount", F.round(F.col("shares") * F.col("nav"), 2))
        .withColumn("amount_diff", F.abs(F.col("amount") - F.col("expected_amount")))
    )
    results["large_amount_mismatches"] = recon.filter(F.col("amount_diff") > 5.00).count()

    for k, v in results.items():
        print(f"[DQ] {k} = {v}")

    return results


def quarantine(df):
    """
    Split df into (clean_df, rejected_df). Rejected rows get a reason tag
    instead of failing the whole batch — this is what lets the pipeline keep
    moving on expected, low-rate source imperfections while still refusing
    to load bad rows into Redshift.
    """
    tagged = df.withColumn(
        "_reject_reason",
        F.when(F.col("shares").isNull(), F.lit("null_shares"))
        .when(F.col("nav").isNull(), F.lit("orphaned_fund_id"))
        .otherwise(F.lit(None)),
    )
    clean_df = tagged.filter(F.col("_reject_reason").isNull()).drop("_reject_reason")
    rejected_df = tagged.filter(F.col("_reject_reason").isNotNull())
    return clean_df, rejected_df


def enforce(results, max_orphaned_pct=0.02, max_null_pct=0.02):
    """
    Fail the job only on genuine anomalies:
    - duplicate_trade_ids > 0 always fails (dedup is supposed to guarantee zero;
      any survivor means the dedup logic itself is broken, not noisy source data)
    - null/orphaned rates are checked as a PERCENTAGE of total rows, not a raw
      count > 0 — a small, expected rate is handled by quarantine() instead,
      and only an abnormal spike (e.g., an upstream schema break) should halt
      the pipeline.
    """
    failures = []
    row_count = max(results["row_count"], 1)

    null_shares_pct = results["null_counts"].get("shares", 0) / row_count
    if null_shares_pct > max_null_pct:
        failures.append(
            f"null shares rate {null_shares_pct:.2%} exceeds threshold {max_null_pct:.0%}"
        )

    orphaned_pct = results["orphaned_fund_ids"] / row_count
    if orphaned_pct > max_orphaned_pct:
        failures.append(
            f"orphaned fund_id rate {orphaned_pct:.2%} exceeds threshold {max_orphaned_pct:.0%}"
        )

    if results["duplicate_trade_ids"] > 0:
        failures.append(f"{results['duplicate_trade_ids']} duplicate trade_ids survived dedup")

    if failures:
        raise ValueError("Data quality checks failed:\n" + "\n".join(failures))
