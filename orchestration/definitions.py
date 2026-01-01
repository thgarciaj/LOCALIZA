"""
Definições do Dagster para execução do pipeline
"""
from dagster import (
    Definitions, 
    define_asset_job,
    ScheduleDefinition,
    DefaultScheduleStatus
)

from .pipeline.assets import (
    download_csv,
    bronze_parquet, 
    silver_valid_rejected,
    dq_report,
    gold_avg_risk_by_region,
    gold_top3_latest_sales,
    execution_manifest
)

# Definir job principal
etl_job = define_asset_job(
    name="etl_job",
    description="Pipeline completo de ETL com qualidade de dados",
    selection=[
        download_csv,
        bronze_parquet,
        silver_valid_rejected, 
        dq_report,
        gold_avg_risk_by_region,
        gold_top3_latest_sales,
        execution_manifest
    ]
)

# Definir schedule (opcional)
etl_schedule = ScheduleDefinition(
    job=etl_job,
    cron_schedule="0 9 * * *",  # Todo dia às 9h
    default_status=DefaultScheduleStatus.STOPPED
)

# Definições principais do Dagster
defs = Definitions(
    assets=[
        download_csv,
        bronze_parquet,
        silver_valid_rejected,
        dq_report, 
        gold_avg_risk_by_region,
        gold_top3_latest_sales,
        execution_manifest
    ],
    jobs=[etl_job],
    schedules=[etl_schedule]
)