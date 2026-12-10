"""Silver -> Gold with DuckDB (SQL).

Reads the silver Parquet files written by Spark and builds the gold tables
that answer the research question:
  - gold/success_by_decade.parquet          all peaks, attempts and success rate per decade
  - gold/success_8000_by_decade_oxygen.parquet  8000 m peaks, with vs without oxygen
  - gold/top_peaks.parquet                  peaks with at least 50 attempts

Usage: uv run python src/03_gold_duckdb.py
"""

import os
import time

import duckdb

BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
ROOT = os.environ.get("DATA_ROOT", f"s3://{BUCKET}/himalaya")

con = duckdb.connect()
if ROOT.startswith("s3://"):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        """CREATE SECRET onyxia (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?,
           ENDPOINT ?, URL_STYLE 'path', REGION 'us-east-1')""",
        [
            os.environ["AWS_ACCESS_KEY_ID"],
            os.environ["AWS_SECRET_ACCESS_KEY"],
            os.environ.get("AWS_SESSION_TOKEN", ""),
            os.environ["AWS_S3_ENDPOINT"],
        ],
    )

else:
    os.makedirs(f"{ROOT}/gold", exist_ok=True)

t0 = time.time()
con.execute(f"CREATE VIEW exp AS SELECT * FROM read_parquet('{ROOT}/silver/expeditions/*.parquet')")

# An attempt is an expedition which really tried to climb (outcome success or failure)
GOLD = {
    "success_by_decade": """
        SELECT decade,
               count(*)                                   AS attempts,
               count(*) FILTER (WHERE is_success)         AS successes,
               round(100.0 * avg(is_success::int), 1)     AS success_rate_pct,
               sum(member_deaths)                         AS member_deaths,
               round(100.0 * sum(member_deaths) / nullif(sum(members), 0), 2) AS deaths_per_100_members
        FROM exp
        WHERE outcome <> 'not_attempted' AND decade >= 1950
        GROUP BY decade ORDER BY decade""",
    "success_8000_by_decade_oxygen": """
        SELECT decade, oxygen_used,
               count(*)                                   AS attempts,
               count(*) FILTER (WHERE is_success)         AS successes,
               round(100.0 * avg(is_success::int), 1)     AS success_rate_pct
        FROM exp
        WHERE outcome <> 'not_attempted' AND is_8000er AND decade >= 1950
        GROUP BY ALL ORDER BY decade, oxygen_used""",
    "top_peaks": """
        SELECT peak_name, any_value(height_m) AS height_m,
               count(*)                                   AS attempts,
               round(100.0 * avg(is_success::int), 1)     AS success_rate_pct,
               round(100.0 * avg(oxygen_used::int), 1)    AS oxygen_share_pct
        FROM exp
        WHERE outcome <> 'not_attempted'
        GROUP BY peak_name HAVING count(*) >= 50
        ORDER BY attempts DESC""",
}

for name, sql in GOLD.items():
    con.execute(f"COPY ({sql}) TO '{ROOT}/gold/{name}.parquet' (FORMAT parquet)")
    print(f"== gold/{name}.parquet")
    print(con.sql(f"SELECT * FROM read_parquet('{ROOT}/gold/{name}.parquet')"))

print(f"gold written to {ROOT}/gold in {time.time() - t0:.1f} s")
