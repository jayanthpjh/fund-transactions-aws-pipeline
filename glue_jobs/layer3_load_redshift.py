import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame

args = getResolvedOptions(
    sys.argv,
    ["JOB_NAME", "curated_path", "redshift_connection", "redshift_tmp_dir"],
)

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

df = spark.read.parquet(args["curated_path"])

# The Redshift DDL (staging.fund_trades / fund_trades_staging) was written in
# this column order. The join in layer2_transform.py puts fund_id first
# (Spark places the join key first), so it no longer matches — the connector
# loads positionally, so an unmatched order silently mismatches column types
# rather than throwing an obvious error. Explicitly reorder to match the DDL.
df = df.select(
    "trade_id", "account_id", "fund_id", "trade_type", "shares",
    "trade_date", "settlement_date", "amount", "fund_name",
    "fund_category", "nav", "position_value",
)

dynamic_frame = DynamicFrame.fromDF(df, glueContext, "curated_df")

try:
    glueContext.write_dynamic_frame.from_jdbc_conf(
        frame=dynamic_frame,
        catalog_connection=args["redshift_connection"],
        connection_options={
            "dbtable": "staging.fund_trades_staging",
            "database": "fund_platform",
            "preactions": "TRUNCATE TABLE staging.fund_trades_staging;",
            "postactions": (
                "DELETE FROM staging.fund_trades USING staging.fund_trades_staging s "
                "WHERE staging.fund_trades.trade_id = s.trade_id; "
                "INSERT INTO staging.fund_trades "
                "(trade_id, account_id, fund_id, trade_type, shares, trade_date, "
                "settlement_date, amount, fund_name, fund_category, nav, position_value) "
                "SELECT trade_id, account_id, fund_id, trade_type, shares, trade_date, "
                "settlement_date, amount, fund_name, fund_category, nav, position_value "
                "FROM staging.fund_trades_staging;"
            ),
        },
        redshift_tmp_dir=args["redshift_tmp_dir"],
    )
    print("[layer3_load_redshift] Load + merge succeeded")
except Exception as e:
    print(f"[layer3_load_redshift] Redshift load failed: {e}")
    raise

job.commit()
