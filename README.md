# Himalayan expeditions: does bottled oxygen make the difference?

**Authors**: MOHAMED TELMIDY Khaled — RAMAKAVELO Henintsoa (ECE ING4, Gr06)

## Prerequisites

- Onyxia service `vscode-pyspark` (Spark 4, Java, `aws` CLI), with the S3 credentials of the
  account loaded (Onyxia "Mon compte > Connexion au stockage", script AWS CLI)
- Python packages: `pip install -r src/requirements.txt` (DuckDB; PySpark is provided by the image)

## Dataset

- Name: Himalayan Climbing Expeditions (The Himalayan Database, E. Hawley), TidyTuesday 2020-09-22
- URL: <https://github.com/rfordatascience/tidytuesday/tree/master/data/2020/2020-09-22>
  (origin: <https://www.himalayandatabase.com/>)
- License: no explicit license; public data redistributed by TidyTuesday for educational use, source cited
- Download date: 2026-12-10
- Size: `expeditions.csv` 1 372 293 bytes (10 364 rows) + `peaks.csv` 29 251 bytes (468 rows) = **1.40 MB**

## Problem statement

Has the success rate of Himalayan expeditions increased since 1950? On the 8000 m peaks, how
much higher is the success rate of expeditions using bottled oxygen, decade by decade?

## S3 paths

Bucket: `s3://<onyxia-namespace>/` (Onyxia user bucket, `$LAB_BUCKET_NAME`)

| Layer      | Prefix                         | Content                                     |
| ---------- | ------------------------------ | ------------------------------------------- |
| Raw        | `himalaya/bronze/`             | `expeditions.csv`, `peaks.csv` (unchanged)  |
| Processed  | `himalaya/silver/`             | `expeditions/`, `peaks/` (Parquet, Spark)   |
| Rejected   | `himalaya/quarantine/`         | `expeditions/` (rows with an unknown peak)  |
| Final      | `himalaya/gold/`               | 3 Parquet tables (DuckDB)                   |

## Reproduction

```bash
git clone <repo-url> && cd bigdata_project
export LAB_BUCKET_NAME=$KUBERNETES_NAMESPACE
eval "$(aws configure export-credentials --profile default --format env)"  # refresh the S3 credentials
pip install -r src/requirements.txt

bash src/01_upload_bronze.sh                  # 1. download the CSV files, upload them to bronze
python src/02_silver_spark.py                 # 2. Spark: clean, type, deduplicate -> silver + quarantine
python src/03_gold_duckdb.py                  # 3. DuckDB: gold tables answering the question
aws s3 cp "s3://$LAB_BUCKET_NAME/himalaya/bronze/" /tmp/bronze/ --recursive
python src/04_verify_raw.py /tmp/bronze       # 4. independent check from the raw CSV (prints PASSED)
python src/05_benchmark_duckdb_silver.py      # 5. alternative measured: silver step in DuckDB
```

Each step overwrites its output, so any step can be rerun alone. If a step fails with a
`403`/`InvalidAccessKeyId` error, the temporary S3 credentials expired: reload them (Onyxia
script, then the `eval` line) and rerun the step. `DATA_ROOT=./data` runs the pipeline on local
files instead of S3. Screenshots of each step are in `evidence/`; `k8s/` is empty because the
pipeline runs inside the Onyxia service, without additional Kubernetes resources.

## Evidence

| File | What it shows |
|---|---|
| `01_bronze_upload_s3.jpg` | Upload of the 2 raw CSV files to `bronze/` (md5, sizes, S3 listing) |
| `02_spark_silver_trace.jpg` | Spark silver run: row counts and data-quality rules |
| `03_duckdb_gold_trace.jpg` | DuckDB gold run: 8000 m / oxygen table written to S3 |
| `04_verification_and_benchmark.jpg` | Independent check (`VERIFICATION PASSED`) and DuckDB vs Spark benchmark |
| `05_s3_bucket_raw_and_processed.jpg` | Bucket content: raw (bronze) and processed (silver, quarantine, gold) |
