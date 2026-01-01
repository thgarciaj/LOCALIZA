#!/bin/bash

echo "========================================"
echo "Local Data Pipeline - Initialization"
echo "========================================"

echo "[INFO] Checking Python..."
python3 --version
if [ $? -ne 0 ]; then
    echo "[ERROR] Python not found. Install Python 3.11+"
    exit 1
fi

echo "[INFO] Creating virtual environment..."
if [ ! -d "venv" ]; then
    python3 -m venv venv
fi

echo "[INFO] Activating virtual environment..."
source venv/bin/activate

echo "[INFO] Installing dependencies..."
pip install -r requirements.txt

echo "[INFO] Executing pipeline..."
export DAGSTER_HOME=$(pwd)
python -m dagster job execute -j etl_job -f workspace.py

echo "[INFO] Pipeline executed successfully!"
echo "[INFO] Results available at:"
echo "         - storage/gold/avg_risk_by_region.parquet"
echo "         - storage/gold/top3_latest_sales.parquet"
echo "         - storage/manifest/execution_manifest.json"
echo "         - storage/dq/dq_report.json"