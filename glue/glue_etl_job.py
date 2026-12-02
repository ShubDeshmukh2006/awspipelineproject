import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
glue_ctx = GlueContext(SparkContext())
job = Job(glue_ctx)
job.init(args["JOB_NAME"], args)

SOURCE_DATABASE = "weather_db"
SOURCE_TABLE = "processed"
TARGET_S3_PATH = "s3://your-name-final-data/final/"

df = glue_ctx.create_dynamic_frame.from_catalog(
    database=SOURCE_DATABASE,
    table_name=SOURCE_TABLE,
    transformation_ctx="source",
).toDF()

df = df.dropna(subset=["temp", "rh", "wind_spd", "timestamp_utc"])

for c in ["temp", "app_temp", "rh", "wind_spd", "solar_rad", "precip", "pres", "dewpt"]:
    df = df.withColumn(c, F.round(F.col(c), 2))

# precip is in mm over the 3h window
df = df.withColumn(
    "weather_category",
    F.when(F.col("precip") > 0.1, "Rainy")
    .when(F.col("clouds") > 75, "Overcast")
    .when(F.col("clouds") > 40, "Partly Cloudy")
    .otherwise("Clear"),
)

# the source data is metric (Celsius, m/s, mb), so the names say so
final = df.select(
    F.col("timestamp_utc").alias("timestamp"),
    F.col("temp").alias("temperature_c"),
    F.col("app_temp").alias("feels_like_c"),
    F.col("rh").alias("humidity_pct"),
    F.col("wind_spd").alias("wind_speed_ms"),
    F.col("wind_cdir_full").alias("wind_direction"),
    F.col("precip").alias("precipitation_mm"),
    F.col("clouds").alias("cloud_cover_pct"),
    F.col("solar_rad").alias("solar_radiation_wm2"),
    F.col("uv").alias("uv_index"),
    F.col("pres").alias("pressure_mb"),
    F.col("dewpt").alias("dew_point_c"),
    "weather_category",
    F.col("`description(output)`").alias("sky_description"),
)

# single file so the QuickSight manifest only has one URI to point at
out = DynamicFrame.fromDF(final.coalesce(1), glue_ctx, "out")
glue_ctx.write_dynamic_frame.from_options(
    frame=out,
    connection_type="s3",
    connection_options={"path": TARGET_S3_PATH},
    format="csv",
    format_options={"withHeader": True},
    transformation_ctx="sink",
)

job.commit()
