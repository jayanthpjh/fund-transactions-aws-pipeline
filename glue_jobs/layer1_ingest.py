import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

args = getResolvedOptions(sys.argv, ["JOB_NAME", "raw_path", "curated_path"])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# Read raw CSV as-is (job bookmarks track which files have already been processed)
dynamic_frame = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    connection_options={"paths": [args["raw_path"]], "recurse": True},
    format="csv",
    format_options={"withHeader": True},
    transformation_ctx="raw_trades_bookmarked",
)

df = dynamic_frame.toDF()
print(f"[layer1_ingest] Row count read: {df.count()}")

df.write.mode("append").parquet(args["curated_path"])

job.commit()
