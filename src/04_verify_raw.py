"""Independent verification of the gold results.

Recomputes, from the raw bronze CSV files and with the Python standard library
only (no Spark, no DuckDB SQL), the success rate on 8000 m peaks per decade,
with and without oxygen, then compares it with the gold table.

Usage:
  aws s3 cp s3://$LAB_BUCKET_NAME/himalaya/bronze/ /tmp/bronze/ --recursive
  uv run python src/04_verify_raw.py /tmp/bronze
"""

import csv
import os
import sys
from collections import defaultdict

import duckdb

raw_dir = sys.argv[1] if len(sys.argv) > 1 else "/tmp/bronze"
BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
ROOT = os.environ.get("DATA_ROOT", f"s3://{BUCKET}/himalaya")
NOT_ATTEMPTED = {"Did not attempt climb", "Did not reach base camp", "Attempt rumoured", "Unknown"}

with open(f"{raw_dir}/peaks.csv", newline="") as f:
    height = {r["peak_id"]: int(r["height_metres"]) for r in csv.DictReader(f)}

counts = defaultdict(lambda: [0, 0])  # (decade, oxygen) -> [attempts, successes]
with open(f"{raw_dir}/expeditions.csv", newline="") as f:
    for r in csv.DictReader(f):
        h = height.get(r["peak_id"])
        if h is None or h < 8000 or r["termination_reason"] in NOT_ATTEMPTED:
            continue
        decade = int(r["year"]) // 10 * 10
        if decade < 1950:
            continue
        key = (decade, r["oxygen_used"] == "TRUE")
        counts[key][0] += 1
        counts[key][1] += r["termination_reason"] == "Success (main peak)"

con = duckdb.connect()
if ROOT.startswith("s3://"):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        "CREATE SECRET (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, ENDPOINT ?, URL_STYLE 'path', REGION 'us-east-1')",
        [os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
         os.environ.get("AWS_SESSION_TOKEN", ""), os.environ["AWS_S3_ENDPOINT"]],
    )
gold = {
    (d, o): (a, s)
    for d, o, a, s in con.execute(
        f"SELECT decade, oxygen_used, attempts, successes FROM read_parquet('{ROOT}/gold/success_8000_by_decade_oxygen.parquet')"
    ).fetchall()
}

ok = True
print(f"{'decade':>6} {'oxygen':>6} {'raw':>11} {'gold':>11}  check")
for key in sorted(set(counts) | set(gold)):
    raw = tuple(counts.get(key, (0, 0)))
    g = gold.get(key, (0, 0))
    same = raw == tuple(g)
    ok &= same
    print(f"{key[0]:>6} {str(key[1]):>6} {raw[1]:>5}/{raw[0]:<5} {g[1]:>5}/{g[0]:<5}  {'OK' if same else 'DIFF'}")
print("VERIFICATION", "PASSED" if ok else "FAILED")
sys.exit(0 if ok else 1)
