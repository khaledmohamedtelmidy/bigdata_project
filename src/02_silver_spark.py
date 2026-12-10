"""Bronze -> Silver with PySpark.

Reads the raw CSV files of the Himalayan Database from the S3 bronze prefix,
cleans and types them with an explicit schema, and writes:
  - silver/expeditions/  (Parquet, one row per expedition)
  - silver/peaks/        (Parquet, one row per peak)
  - quarantine/expeditions/ (Parquet, rejected rows with the reason)

Usage (Onyxia, vscode-pyspark service):
  uv run python src/02_silver_spark.py
Environment: AWS_* credentials and AWS_S3_ENDPOINT (Onyxia), LAB_BUCKET_NAME
(defaults to KUBERNETES_NAMESPACE). DATA_ROOT overrides the root path, e.g.
DATA_ROOT=./data for a local run.
"""

import os
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
ROOT = os.environ.get("DATA_ROOT", f"s3a://{BUCKET}/himalaya")

# The Onyxia service is limited to 2 GiB of memory: a small driver is enough for 1.4 MB
builder = (
    SparkSession.builder.appName("himalaya-silver").master("local[*]")
    .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "512m"))
    .config("spark.sql.shuffle.partitions", "4")
)
if ROOT.startswith("s3a://"):
    builder = (
        builder.config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()

# Explicit schema: every column is read as text, "NA" is the null marker of the
# source. Types are applied below, so a bad value becomes NULL and is counted
# instead of silently changing the inferred type of a column.
EXP_COLS = [
    "expedition_id", "peak_id", "peak_name", "year", "season", "basecamp_date",
    "highpoint_date", "termination_date", "termination_reason", "highpoint_metres",
    "members", "member_deaths", "hired_staff", "hired_staff_deaths", "oxygen_used",
    "trekking_agency",
]
PEAK_COLS = [
    "peak_id", "peak_name", "peak_alternative_name", "height_metres", "climbing_status",
    "first_ascent_year", "first_ascent_country", "first_ascent_expedition_id",
]


def read_csv(name, cols):
    schema = StructType([StructField(c, StringType(), True) for c in cols])
    return spark.read.csv(f"{ROOT}/bronze/{name}.csv", header=True, schema=schema, nullValue="NA")


exp_raw = read_csv("expeditions", EXP_COLS)
peaks_raw = read_csv("peaks", PEAK_COLS)

# ---------------------------------------------------------------- peaks
peaks = peaks_raw.select(
    F.trim("peak_id").alias("peak_id"),
    F.trim("peak_name").alias("peak_name"),
    F.col("height_metres").cast("int").alias("height_m"),
    F.trim("climbing_status").alias("climbing_status"),
    # One first ascent year is "201": an impossible value, set to NULL
    F.when(F.col("first_ascent_year").cast("int").between(1900, 2025),
           F.col("first_ascent_year").cast("int")).alias("first_ascent_year"),
    F.trim("first_ascent_country").alias("first_ascent_country"),
).withColumn("is_8000er", F.col("height_m") >= 8000)

# ---------------------------------------------------------------- expeditions
SUCCESS = ["Success (main peak)"]
NOT_ATTEMPTED = ["Did not attempt climb", "Did not reach base camp", "Attempt rumoured", "Unknown"]

exp = exp_raw.select(
    F.trim("expedition_id").alias("expedition_id"),
    F.trim("peak_id").alias("peak_id"),
    F.col("year").cast("int").alias("year"),
    F.when(F.col("season") == "Unknown", None).otherwise(F.col("season")).alias("season"),
    F.to_date("basecamp_date").alias("basecamp_date"),
    F.to_date("highpoint_date").alias("highpoint_date"),
    F.to_date("termination_date").alias("termination_date"),
    F.trim("termination_reason").alias("termination_reason"),
    F.col("highpoint_metres").cast("int").alias("highpoint_m"),
    F.col("members").cast("int").alias("members"),
    F.col("member_deaths").cast("int").alias("member_deaths"),
    F.col("hired_staff").cast("int").alias("hired_staff"),
    F.col("hired_staff_deaths").cast("int").alias("hired_staff_deaths"),
    (F.upper("oxygen_used") == "TRUE").alias("oxygen_used"),
    F.trim("trekking_agency").alias("trekking_agency"),
)

# expedition_id is not unique in the source: KANG10101 is used for two
# different expeditions (1910 and 2010). The surrogate key adds the year.
exp = exp.withColumn("expedition_key", F.concat_ws("_", "expedition_id", F.col("year").cast("string")))

# Deduplicate exact replays of the bronze layer (same key): keep one row
dedup = Window.partitionBy("expedition_key").orderBy(F.col("termination_date").desc_nulls_last())
exp = exp.withColumn("_rn", F.row_number().over(dedup)).filter("_rn = 1").drop("_rn")

exp = (
    exp.join(peaks.select("peak_id", "peak_name", "height_m", "is_8000er"), "peak_id", "left")
    .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
    .withColumn(
        "outcome",
        F.when(F.col("termination_reason").isin(SUCCESS), "success")
        .when(F.col("termination_reason").isin(NOT_ATTEMPTED), "not_attempted")
        .otherwise("failure"),
    )
    .withColumn("is_success", F.col("outcome") == "success")
    # A high point above the summit of the peak is impossible: set to NULL
    .withColumn("highpoint_above_peak", F.col("highpoint_m") > F.col("height_m"))
    .withColumn("highpoint_m", F.when(F.col("highpoint_above_peak"), None).otherwise(F.col("highpoint_m")))
)

# Quarantine: rows that cannot be linked to a peak
quarantine = exp.filter(F.col("height_m").isNull()).withColumn("reason", F.lit("unknown peak_id"))
silver = exp.filter(F.col("height_m").isNotNull())

silver.write.mode("overwrite").parquet(f"{ROOT}/silver/expeditions")
peaks.write.mode("overwrite").parquet(f"{ROOT}/silver/peaks")
quarantine.write.mode("overwrite").parquet(f"{ROOT}/quarantine/expeditions")

# Data quality report, printed in the execution trace
stats = {
    "bronze_expeditions": exp_raw.count(),
    "bronze_peaks": peaks_raw.count(),
    "silver_expeditions": silver.count(),
    "silver_peaks": peaks.count(),
    "quarantine_unknown_peak": quarantine.count(),
    "duplicated_expedition_id": exp_raw.groupBy("expedition_id").count().filter("count > 1").count(),
    "highpoint_above_peak": silver.filter("highpoint_above_peak").count(),
    "missing_basecamp_date": silver.filter("basecamp_date IS NULL").count(),
    "missing_highpoint_m": silver.filter("highpoint_m IS NULL").count(),
    "members_zero": silver.filter("members = 0").count(),
    "not_attempted": silver.filter("outcome = 'not_attempted'").count(),
    "season_unknown": silver.filter("season IS NULL").count(),
}
for k, v in stats.items():
    print(f"{k:28s} {v}")
print(f"silver written to {ROOT}/silver in {time.time() - t0:.1f} s")
spark.stop()
