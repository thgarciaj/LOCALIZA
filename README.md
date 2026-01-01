# ETL Pipeline with Dagster
# Autor: Thiago Garcia Joao, 01/01/2026

A data pipeline that downloads a CSV from Google Drive, processes it through Bronze/Silver/Gold layers, applies data quality validations, and generates analytics outputs.

## What it does

Takes a 175MB CSV file with transaction data (~1M records) and:
- Downloads and converts to Parquet (Bronze)
- Validates and separates valid/rejected records (Silver)
- Generates two analytics tables (Gold):
  - Average risk score by region
  - Top 3 addresses by transaction amount (latest sale only)
- Creates data quality report and execution manifest

## Quick Start

### Prerequisites

- Python 3.11+
- Windows/Linux/Mac

### Installation

```bash
# Clone/download the project
cd DESAFIO_LOC

# Install dependencies
pip install -r requirements.txt

# Run the pipeline directly with Dagster CLI
dagster job execute -j etl_job -f workspace.py
```

Or use the provided scripts for automated setup:

```bash
# Windows
.\scripts\run_pipeline.bat

# Linux/Mac
chmod +x scripts/run_pipeline.sh
./scripts/run_pipeline.sh
```

### View Results

After execution, check:
- `storage/gold/avg_risk_by_region.parquet` - Risk analysis by region
- `storage/gold/top3_latest_sales.parquet` - Top 3 transactions
- `storage/dq/dq_report.json` - Data quality metrics
- `storage/manifest/execution_manifest.json` - Full execution audit trail
- `storage/logs/pipeline_*.log` - Execution logs

## Architecture

### Medallion Flow

```
Google Drive (CSV)
    ↓
Landing (storage/landing/)
    ↓
Bronze (storage/bronze/) - Standardized Parquet, 16MB
    ↓
Silver (storage/silver/)
    ├── valid records (~946k, 90%)
    └── rejected records (~102k, 10%) + reasons
    ↓
Gold (storage/gold/)
    ├── avg_risk_by_region.parquet
    └── top3_latest_sales.parquet
```

### Stack

- **Orchestration**: Dagster 1.12.8
- **Processing**: DuckDB 1.4.3 (SQL queries)
- **Storage**: Parquet files
- **Validation**: Custom data quality rules in `dq_rules.json`

## Dagster Assets

The pipeline consists of 7 assets executed in order:

1. **download_csv** - Downloads CSV from Google Drive to `storage/landing/`
2. **bronze_parquet** - Converts CSV to typed Parquet in `storage/bronze/`
3. **silver_valid_rejected** - Applies DQ rules, splits valid/rejected to `storage/silver/`
4. **dq_report** - Generates quality metrics JSON in `storage/dq/`
5. **gold_avg_risk_by_region** - Calculates average risk by region
6. **gold_top3_latest_sales** - Gets top 3 transactions (latest sale per address)
7. **execution_manifest** - Creates audit trail with full lineage

### Viewing in Dagster UI

```bash
dagster dev
```

Then open http://localhost:3000

## Data Quality

### Rules Applied

6 validation rules defined in `orchestration/pipeline/dq_rules.json`:

- **DQ001**: location_region not null/empty, min length 2
- **DQ002**: risk_score between 0-100
- **DQ003**: timestamp valid (after 2000-01-01, not future)
- **DQ004**: transaction_type in ['sale', 'purchase', 'transfer']
- **DQ005**: receiving_address not null, min 20 chars, no spaces
- **DQ006**: amount >= 0, < 10M (fraud threshold)

### Dynamic Query Generation

The validation queries are **generated dynamically** from `dq_rules.json`. The `transformations.py` module reads the `sql_condition` fields and builds WHERE clauses at runtime.

This means:
- Single source of truth for validation logic
- Change rules in JSON, queries update automatically
- No duplicated SQL code

### Rejected Records

When a record fails validation, it goes to `silver_rejected.parquet` with:
- `reject_reason` - Which specific validation failed
- `rule_violated` - Which DQ rule was broken
- `severity_level` - CRITICAL, HIGH, MEDIUM, LOW
- `record_hash` - SHA256 for traceability
- `run_id` - Execution identifier

### Quality Metrics

The DQ report includes:
- Total/valid/rejected counts
- Conformity percentage (typically ~90%)
- Top 3 rejection reasons
- Rules version and hash
- Average risk score of valid data

## Project Structure

```
DESAFIO_LOC/
├── orchestration/
│   ├── definitions.py           # Dagster definitions (jobs, schedules)
│   └── pipeline/
│       ├── assets.py            # 7 Dagster assets
│       ├── transformations.py   # SQL query generators
│       ├── utils.py             # Logging and utilities
│       ├── io_manager.py        # Data contracts validation
│       └── dq_rules.json        # Data quality rules (versioned)
│
├── storage/                     # All data and logs
│   ├── landing/                 # Downloaded CSVs
│   ├── bronze/                  # Standardized Parquet
│   ├── silver/                  # Valid/rejected records
│   ├── gold/                    # Analytics outputs
│   ├── dq/                      # Quality reports
│   ├── manifest/                # Execution manifests
│   ├── logs/                    # Application logs
│   └── dagster_runs/            # Dagster metadata
│
├── scripts/
│   ├── run_pipeline.bat         # Windows launcher
│   └── run_pipeline.sh          # Linux/Mac launcher
│
├── dagster.yaml                 # Dagster instance config
├── requirements.txt             # Python dependencies
├── run_pipeline.py              # Direct execution script
└── workspace.py                 # Dagster workspace entry point
```

## Gold Layer Outputs

### 1. Average Risk by Region

**File**: `storage/gold/avg_risk_by_region.parquet`

**Query**:
```sql
SELECT
    location_region,
    AVG(risk_score) AS avg_risk_score
FROM silver_valid
GROUP BY location_region
ORDER BY avg_risk_score DESC
```

**Schema**:
- `location_region` (string, unique)
- `avg_risk_score` (double)

### 2. Top 3 Latest Sales

**File**: `storage/gold/top3_latest_sales.parquet`

**Query**:
```sql
WITH latest_sale_per_address AS (
    SELECT
        receiving_address,
        amount,
        timestamp,
        ROW_NUMBER() OVER (
            PARTITION BY receiving_address
            ORDER BY timestamp DESC
        ) AS rn
    FROM silver_valid
    WHERE transaction_type = 'sale'
)
SELECT
    receiving_address,
    amount,
    timestamp
FROM latest_sale_per_address
WHERE rn = 1
ORDER BY amount DESC
LIMIT 3
```

**Schema**:
- `receiving_address` (string)
- `amount` (double)
- `timestamp` (bigint)

## Data Contracts

Both Silver and Gold layers have schema contracts that validate:
- Column names and types
- Required fields
- Value ranges
- Unique constraints (where applicable)

If a contract fails, the pipeline raises an error immediately (fail-fast approach).

Contract validation happens in `io_manager.py` using the `DataContract` class.

## Configuration

### CSV Download URL

Edit the URL in `orchestration/pipeline/assets.py` (download_csv asset):

```python
csv_url = "YOUR_GOOGLE_DRIVE_DOWNLOAD_URL"
```

### DQ Rules

Edit `orchestration/pipeline/dq_rules.json`:

```json
{
  "metadata": {
    "version": "1.0.0"
  },
  "validation_rules": [
    {
      "rule_id": "DQ001",
      "field": "location_region",
      "sql_condition": "location_region IS NOT NULL AND ...",
      "severity": "CRITICAL"
    }
  ]
}
```

Queries will regenerate automatically on next run.

### Dagster Storage

All Dagster metadata goes to `storage/dagster_runs/`. Configured in `dagster.yaml`.

## Troubleshooting

### Pipeline fails at download_csv

Check internet connection and Google Drive URL. The file should be publicly accessible.

### High rejection rate (>20%)

Check the DQ report (`storage/dq/dq_report.json`) for top rejection reasons. You may need to adjust validation rules.

### "No module named orchestration"

Make sure you're running from the project root directory and Python path is set correctly.

### Dagster UI shows old runs

Dagster stores run history in `storage/dagster_runs/`. You can delete this folder to clear history (doesn't affect actual data).

### Can't find output files

Check `storage/logs/pipeline_*.log` for errors. Each asset logs its output path.

## Development

### Running Specific Assets

```bash
# Via Dagster CLI
dagster asset materialize -a gold_avg_risk_by_region -f workspace.py

# Via Python
python -c "from dagster import materialize; from orchestration.pipeline.assets import gold_avg_risk_by_region; materialize([gold_avg_risk_by_region])"
```

### Testing DQ Rules

The `transformations.py` module has functions to test query generation:

```python
from orchestration.pipeline.transformations import get_comprehensive_silver_valid_query

print(get_comprehensive_silver_valid_query("my_table"))
```

### Adding New Gold Assets

1. Create asset function in `orchestration/pipeline/assets.py`
2. Add SQL query function in `transformations.py`
3. Define data contract in `io_manager.py` (optional)
4. Add to `ALL_ASSETS` list in `definitions.py`

## Performance

**Typical execution time**: ~25 seconds

- Download: ~6.8s (167MB file)
- Bronze: ~2.7s (CSV → Parquet conversion)
- Silver: ~1.4s (DQ validation on 1M records)
- Gold: ~0.2-0.4s per asset (aggregations)
- Reports: ~0.1-0.2s
- Dagster overhead: ~13s (multiprocess orchestration)

**Storage footprint**:
- Landing: ~167MB (CSV)
- Bronze: ~15MB (Parquet compression, ~91% reduction)
- Silver: ~21MB (valid + rejected)
- Gold: <1MB (aggregated results)

## License

This project is provided as-is for evaluation purposes.
