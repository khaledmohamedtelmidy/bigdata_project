"""Alternative considered: the same bronze -> silver step written in DuckDB SQL.

Applies the same cleaning rules as 02_silver_spark.py, measures the elapsed
time over 5 runs, and checks that it produces the same number of rows and
successes as the Spark silver layer. The timings feed the "alternatives"
section of the report.

Usage: uv run python src/05_benchmark_duckdb_silver.py
"""

import os
import statistics
import time

import duckdb

BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
ROOT = os.environ.get("DATA_ROOT", f"s3://{BUCKET}/himalaya")

con = duckdb.connect()
if ROOT.startswith("s3://"):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        "CREATE SECRET (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, ENDPOINT ?, URL_STYLE 'path', REGION 'us-east-1')",
        [os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
         os.environ.get("AWS_SESSION_TOKEN", ""), os.environ["AWS_S3_ENDPOINT"]],
    )

SILVER_SQL = f"""
WITH p AS (
  SELECT peak_id, try_cast(height_metres AS int) AS height_m
  FROM read_csv('{ROOT}/bronze/peaks.csv', all_varchar = true, nullstr = 'NA')
), e AS (
  SELECT *, expedition_id || '_' || year AS expedition_key
  FROM read_csv('{ROOT}/bronze/expeditions.csv', all_varchar = true, nullstr = 'NA')
  QUALIFY row_number() OVER (PARTITION BY expedition_id || '_' || year
                             ORDER BY try_cast(termination_date AS date) DESC NULLS LAST) = 1
)
SELECT e.expedition_key, try_cast(e.year AS int) // 10 * 10 AS decade,
       termination_reason = 'Success (main peak)' AS is_success,
       upper(oxygen_used) = 'TRUE' AS oxygen_used, p.height_m >= 8000 AS is_8000er
FROM e JOIN p USING (peak_id)
"""

times = []
for _ in range(5):
    t0 = time.perf_counter()
    rows, successes = con.execute(f"SELECT count(*), count(*) FILTER (WHERE is_success) FROM ({SILVER_SQL})").fetchone()
    times.append(time.perf_counter() - t0)

spark_rows, spark_successes = con.execute(
    f"SELECT count(*), count(*) FILTER (WHERE is_success) FROM read_parquet('{ROOT}/silver/expeditions/*.parquet')"
).fetchone()
print(f"duckdb silver: {rows} rows, {successes} successes")
print(f"spark  silver: {spark_rows} rows, {spark_successes} successes")
print("same result:", (rows, successes) == (spark_rows, spark_successes))
print(f"duckdb time over 5 runs: median {statistics.median(times):.3f} s, min {min(times):.3f} s")
