import sys
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType, DateType
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

# dq.validation_rules is packaged separately and attached via
# --extra-py-files (see the upload instructions) so it's importable here.
from dq.validation_rules import validate, enforce, quarantine

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "raw_curated_path", "ref_path", "curated_path", "rejected_path"],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# --- Read Job 1's output (raw passthrough) and the fund reference table ---
trades = spark.read.parquet(args["raw_curated_path"])
fund_ref = spark.read.option("header", True).csv(args["ref_path"])
fund_ref = fund_ref.withColumn("nav", F.col("nav").cast(DecimalType(10, 4)))

# --- 2.1 Type casting ---
trades = (
    trades
    .withColumn("shares", F.col("shares").cast(DecimalType(18, 4)))
    .withColumn("amount", F.col("amount").cast(DecimalType(18, 2)))
    .withColumn("trade_date", F.col("trade_date").cast(DateType()))
    .withColumn("settlement_date", F.col("settlement_date").cast(DateType()))
)

# --- 2.2 Dedup: keep the most recent record per trade_id ---
window_spec = Window.partitionBy("trade_id").orderBy(F.col("trade_date").desc())
trades = (
    trades.withColumn("_rn", F.row_number().over(window_spec))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

# --- 2.3 Join against fund reference (left join preserves orphaned rows so
#          the data quality layer can catch them explicitly) ---
enriched = trades.join(fund_ref, on="fund_id", how="left")

# --- 2.4 Derived fields ---
# NOTE: shares (Decimal 18,4) * nav (Decimal 10,4) produces a Spark-widened
# result type (roughly Decimal 29,8) to avoid precision loss during the
# multiply — F.round() only rounds the VALUE, it does not narrow the
# DECLARED type. Left uncast, this wide type reaches Parquet and then
# mismatches the Redshift table's DECIMAL(18,2) column, which silently
# nulls the value instead of erroring. Cast explicitly to the exact target
# type so what's written matches what Redshift expects.
enriched = enriched.withColumn(
    "position_value",
    F.round(F.col("shares") * F.col("nav"), 2).cast(DecimalType(18, 2)),
)

# --- Data quality: observe full-dataset metrics first (for CloudWatch trend) ---
results = validate(enriched, fund_ref)

# --- Quarantine: split clean rows from bad rows instead of failing the whole batch ---
clean_df, rejected_df = quarantine(enriched)

rejected_count = rejected_df.count()
if rejected_count > 0:
    print(f"[layer2_transform] Quarantining {rejected_count} rejected rows")
    rejected_df.write.mode("append").parquet(args["rejected_path"])

# --- Enforce only on genuine anomalies (dedup bugs, abnormal spikes) ---
enforce(results)

# --- Write only the clean rows, partitioned by trade_date ---
clean_df.write.mode("overwrite").partitionBy("trade_date").parquet(
    args["curated_path"]
)

job.commit()
