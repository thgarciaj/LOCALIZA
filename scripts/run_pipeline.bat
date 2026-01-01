@echo off
echo ========================================
echo Local Data Pipeline - Initialization
echo ========================================

echo [INFO] Checking Python...
python --version
if %errorlevel% neq 0 (
    echo [ERROR] Python not found. Install Python 3.11+
    exit /b 1
)

echo [INFO] Creating virtual environment...
if not exist "venv" (
    python -m venv venv
)

echo [INFO] Activating virtual environment...
call venv\Scripts\activate.bat

echo [INFO] Installing dependencies...
pip install -r requirements.txt

echo [INFO] Executing pipeline...
set DAGSTER_HOME=%cd%
python -m dagster job execute -j etl_job -f workspace.py

echo [INFO] Pipeline executed successfully!
echo [INFO] Results available at:
echo         - storage/gold/avg_risk_by_region.parquet
echo         - storage/gold/top3_latest_sales.parquet
echo         - storage/manifest/execution_manifest.json
echo         - storage/dq/dq_report.json

pause