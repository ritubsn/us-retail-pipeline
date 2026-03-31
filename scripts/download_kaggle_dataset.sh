#!/usr/bin/env bash
set -euo pipefail

RAW_LOCAL_PATH="${RAW_LOCAL_PATH:-/opt/project/data/raw/SampleSuperstore.csv}"
DATA_DIR="$(dirname "$RAW_LOCAL_PATH")"
DATASET_SLUG="${KAGGLE_DATASET_SLUG:-juhi1994/superstore}"

mkdir -p "$DATA_DIR"

echo "Starting Kaggle dataset download..."

if [[ -z "${KAGGLE_USERNAME:-}" || -z "${KAGGLE_KEY:-}" ]]; then
  echo "ERROR: KAGGLE_USERNAME and KAGGLE_KEY must be set"
  exit 1
fi

# Clean directory
rm -rf "$DATA_DIR"/*
mkdir -p "$DATA_DIR"

# Download dataset
kaggle datasets download \
  -d "$DATASET_SLUG" \
  -p "$DATA_DIR" \
  --unzip

echo "Download complete."

echo "Files downloaded:"
find "$DATA_DIR" -type f

# Find Excel or CSV
DATA_FILE=$(find "$DATA_DIR" -type f \( -iname "*.csv" -o -iname "*.xls" -o -iname "*.xlsx" \) | head -n 1)

if [[ -z "$DATA_FILE" ]]; then
  echo "ERROR: No data file found"
  exit 1
fi

echo "Found file: $DATA_FILE"

# If Excel → convert to CSV
if [[ "$DATA_FILE" == *.xls || "$DATA_FILE" == *.xlsx ]]; then
  echo "Converting Excel to CSV..."

  python3 <<EOF
import pandas as pd
df = pd.read_excel("$DATA_FILE")
df.to_csv("$RAW_LOCAL_PATH", index=False)
EOF

  echo "Converted to CSV: $RAW_LOCAL_PATH"

else
  mv "$DATA_FILE" "$RAW_LOCAL_PATH"
  echo "CSV ready: $RAW_LOCAL_PATH"
fi
