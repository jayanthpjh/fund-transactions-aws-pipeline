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


def enforce(results, max_orphaned=0):
    """Raise (failing the Glue job) if any check breaches its threshold."""
    failures = []
    if any(v > 0 for v in results["null_counts"].values()):
        failures.append(f"Null values found in required columns: {results['null_counts']}")
    if results["orphaned_fund_ids"] > max_orphaned:
        failures.append(f"{results['orphaned_fund_ids']} trades reference an unknown fund_id")
    if results["duplicate_trade_ids"] > 0:
        # NOTE: dedup runs BEFORE this check in layer2_transform.py, so any
        # duplicates surfacing here indicate the dedup step itself has a bug —
        # not just noisy source data.
        failures.append(f"{results['duplicate_trade_ids']} duplicate trade_ids survived dedup")
    if failures:
        raise ValueError("Data quality checks failed:\n" + "\n".join(failures))