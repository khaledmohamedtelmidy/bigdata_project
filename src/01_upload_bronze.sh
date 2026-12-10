#!/usr/bin/env bash
# Download the raw dataset (TidyTuesday 2020-09-22, The Himalayan Database)
# and store it unchanged in the bronze prefix of the Onyxia S3 bucket.
set -euo pipefail

BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
SRC="https://raw.githubusercontent.com/rfordatascience/tidytuesday/master/data/2020/2020-09-22"
mkdir -p data/bronze

for f in expeditions.csv peaks.csv; do
  curl -sSfL "$SRC/$f" -o "data/bronze/$f"
  aws s3 cp "data/bronze/$f" "s3://$BUCKET/himalaya/bronze/$f" \
    --metadata "source=tidytuesday-2020-09-22,downloaded=$(date -u +%F)"
done

md5sum data/bronze/*.csv
du -ch data/bronze/*.csv
aws s3 ls "s3://$BUCKET/himalaya/bronze/"
