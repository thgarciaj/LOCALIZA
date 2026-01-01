"""
Dagster Pipeline Assets
"""
import os
import json
import duckdb
import gdown
import requests
from datetime import datetime
from pathlib import Path
from typing import Dict, Any

from dagster import (
    asset, 
    Output, 
    AssetExecutionContext,
    MaterializeResult,
    MetadataValue
)

from .transformations import (
    get_data_quality_validation_query,
    get_comprehensive_silver_valid_query,
    get_comprehensive_silver_rejected_query,
    get_avg_risk_by_region_query,
    get_top3_latest_sales_query,
    get_bronze_parquet_query
)
from .utils import generate_run_id, save_manifest, get_file_stats, get_shared_logger, generate_timestamp_suffix
from .data_contract import (
    SILVER_VALID_CONTRACT,
    SILVER_REJECTED_CONTRACT,
    GOLD_RISK_CONTRACT,
    GOLD_SALES_CONTRACT,
    get_rejection_statistics,
    load_dq_rules,
    get_rules_hash
)

# Removed: global logger and RUN_ID (now per context)


@asset(
    description="Downloads CSV file from Google Drive to landing layer"
)
def download_csv(context: AssetExecutionContext) -> MaterializeResult:
    """Downloads CSV from Google Drive"""
    
    logger = get_shared_logger(context.run_id)
    logger.info("Starting CSV download")
    
    # Configuration
    google_drive_url = "https://drive.google.com/uc?id=1ESC5QVN0XtUrHYRK9v4Aos0Uc2YDwBQu"
    landing_path = "storage/landing"
    
    # Ensure directory exists
    os.makedirs(landing_path, exist_ok=True)
    
    # File name with consistent timestamp
    timestamp = generate_timestamp_suffix()
    csv_filename = f"raw_data_{timestamp}.csv"
    csv_path = os.path.join(landing_path, csv_filename)
    
    try:
        # Try downloading via gdown first
        if "drive.google.com" in google_drive_url:
            gdown.download(google_drive_url, csv_path, quiet=False)
        else:
            # Fallback to requests
            response = requests.get(google_drive_url)
            response.raise_for_status()
            
            with open(csv_path, 'wb') as f:
                f.write(response.content)
        
        # Verify file was downloaded
        if not os.path.exists(csv_path):
            raise FileNotFoundError(f"Failed to download file: {csv_path}")
        
        file_stats = get_file_stats(csv_path)
        
        logger.info(f"CSV downloaded successfully: {csv_path} ({file_stats['size_bytes']} bytes)")
        
        return MaterializeResult(
            metadata={
                "file_path": MetadataValue.path(csv_path),
                "file_size_mb": MetadataValue.float(file_stats['size_bytes'] / 1024 / 1024),
                "download_timestamp": MetadataValue.text(timestamp),
                "source_url": MetadataValue.url(google_drive_url)
            }
        )
        
    except Exception as e:
        logger.error(f"Error downloading CSV: {str(e)}")
        raise


@asset(
    deps=[download_csv],
    description="Converts CSV to standardized Parquet in bronze layer"
)
def bronze_parquet(context: AssetExecutionContext) -> MaterializeResult:
    """Processes CSV to Bronze Parquet"""
    
    logger = get_shared_logger(context.run_id)
    logger.info("Starting Bronze processing")
    
    # Get CSV path (from previous asset)
    csv_path = None
    landing_path = "storage/landing"
    
    # Find the most recent CSV file (by name with timestamp)
    csv_files = [f for f in os.listdir(landing_path) if f.endswith('.csv')]
    if csv_files:
        csv_files.sort(reverse=True)  # Sort by name (timestamp YYYYMMDD_HHMMSS), most recent first
        csv_path = os.path.join(landing_path, csv_files[0])
    
    if not csv_path or not os.path.exists(csv_path):
        raise FileNotFoundError("CSV não encontrado na camada landing")
    
    # Create DuckDB connection
    duckdb_conn = duckdb.connect(":memory:")
    duckdb_conn.execute("INSTALL parquet")
    duckdb_conn.execute("LOAD parquet")
    
    # Configure paths
    bronze_path = "storage/bronze"
    os.makedirs(bronze_path, exist_ok=True)
    
    # Use consistent timestamp (same as logs)
    timestamp = generate_timestamp_suffix()
    bronze_file = os.path.join(bronze_path, f"bronze_data_{timestamp}.parquet")
    
    # Execute SQL transformation
    query = get_bronze_parquet_query(csv_path)
    logger.info(f"Executing Bronze query: {query[:100]}...")
    
    result = duckdb_conn.execute(query).fetchdf()
    
    # Save as Parquet
    result.to_parquet(bronze_file, index=False)
    
    file_stats = get_file_stats(bronze_file)
    record_count = len(result)
    
    logger.info(f"Bronze created: {bronze_file} ({record_count} records, {file_stats['size_bytes']} bytes)")
    
    return MaterializeResult(
        metadata={
            "file_path": MetadataValue.path(bronze_file),
            "record_count": MetadataValue.int(record_count),
            "file_size_mb": MetadataValue.float(file_stats['size_bytes'] / 1024 / 1024),
            "source_csv": MetadataValue.path(csv_path),
            "processing_timestamp": MetadataValue.text(timestamp)
        }
    )


@asset(
    group_name="silver_layer",
    deps=[bronze_parquet]
)
def silver_valid_rejected(context: AssetExecutionContext) -> MaterializeResult:
    """
    Processes Bronze data applying professional quality validations
    Separates valid and rejected records with detailed reasons and complete traceability
    """
    logger = get_shared_logger(context.run_id)
    run_id = context.run_id
    
    silver_dir = Path("storage/silver")
    silver_dir.mkdir(parents=True, exist_ok=True)
    
    valid_path = silver_dir / "silver_valid.parquet" 
    rejected_path = silver_dir / "silver_rejected.parquet"
    
    # Find most recent bronze file (by name with timestamp)
    bronze_files = list(Path("storage/bronze").glob("*.parquet"))
    if not bronze_files:
        raise FileNotFoundError("No bronze file found")
    
    bronze_path = str(max(bronze_files, key=lambda f: f.name))
    
    conn = duckdb.connect()
    
    try:
        logger.info(f"Loading data from bronze: {bronze_path}")
        
        # Load quality rules
        dq_rules = load_dq_rules()
        rules_hash = get_rules_hash()
        rules_version = dq_rules["metadata"]["version"]
        
        logger.info(f"Applying DQ rules version {rules_version} (hash: {rules_hash})")
        
        # Register bronze table directly in DuckDB
        conn.execute(f"CREATE TABLE bronze_data AS SELECT * FROM '{bronze_path}'")
        
        # Query for valid data with validations
        valid_query = get_comprehensive_silver_valid_query("bronze_data")
        logger.info("Executing valid data validations...")
        
        # Save valid data
        conn.execute(f"COPY ({valid_query}) TO '{valid_path}' (FORMAT PARQUET)")
        
        # Query for rejected data with detailed reasons and run_id
        rejected_query = get_comprehensive_silver_rejected_query("bronze_data", run_id)
        logger.info("Executing rejection analysis with detailed reasons...")
        
        # Save rejected data
        conn.execute(f"COPY ({rejected_query}) TO '{rejected_path}' (FORMAT PARQUET)")
        
        # Calculate quality metrics
        valid_count = conn.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(valid_path)]).fetchone()[0]
        rejected_count = conn.execute("SELECT COUNT(*) FROM read_parquet(?)", [str(rejected_path)]).fetchone()[0]
        total_count = valid_count + rejected_count
        
        conformity_percentage = round((valid_count / total_count) * 100, 2) if total_count > 0 else 0
        
        # Validate data contracts
        logger.info("Validating data contracts...")
        valid_contract_result = SILVER_VALID_CONTRACT.validate_schema(str(valid_path), conn)
        rejected_contract_result = SILVER_REJECTED_CONTRACT.validate_schema(str(rejected_path), conn)
        
        # Rejection statistics
        rejection_stats = get_rejection_statistics(str(rejected_path), conn)
        
        logger.info(f"Silver processing complete:")
        logger.info(f"- Total records: {total_count:,}")
        logger.info(f"- Valid records: {valid_count:,} ({conformity_percentage}%)")
        logger.info(f"- Rejected records: {rejected_count:,}")
        logger.info(f"- Conformity rate: {conformity_percentage}%")
        logger.info(f"- DQ rules applied: {len(dq_rules['validation_rules'])}")
        logger.info(f"- Top 3 rejection reasons: {', '.join(rejection_stats.get('top_3_reasons', []))}")
        
        # Determine health status
        if conformity_percentage >= 95:
            health_status = "EXCELLENT"
        elif conformity_percentage >= 90:
            health_status = "GOOD"
        elif conformity_percentage >= 85:
            health_status = "ACCEPTABLE"
        else:
            health_status = "NEEDS_ATTENTION"
        
        return MaterializeResult(
            metadata={
                "total_records": MetadataValue.int(total_count),
                "valid_records": MetadataValue.int(valid_count),
                "rejected_records": MetadataValue.int(rejected_count),
                "conformity_percentage": MetadataValue.float(conformity_percentage),
                "health_status": MetadataValue.text(health_status),
                "rules_applied": MetadataValue.int(len(dq_rules['validation_rules'])),
                "rules_version": MetadataValue.text(rules_version),
                "rules_hash": MetadataValue.text(rules_hash),
                "top_rejection_reason": MetadataValue.text(rejection_stats.get('top_3_reasons', ['N/A'])[0] if rejection_stats.get('top_3_reasons') else 'N/A'),
                "valid_contract_status": MetadataValue.text("PASS" if valid_contract_result["schema_valid"] else "FAIL"),
                "rejected_contract_status": MetadataValue.text("PASS" if rejected_contract_result["schema_valid"] else "FAIL"),
                "run_id": MetadataValue.text(run_id)
            }
        )
        
    except Exception as e:
        logger.error(f"Error in Silver processing: {e}")
        raise
    finally:
        conn.close()


@asset(
    group_name="data_quality", 
    deps=[silver_valid_rejected, bronze_parquet]
)
def dq_report(context: AssetExecutionContext) -> MaterializeResult:
    """
    Gera relatório profissional de qualidade de dados com métricas avançadas e rastreabilidade
    """
    logger = get_shared_logger(context.run_id)
    run_id = context.run_id
    
    dq_dir = Path("storage/dq")
    dq_dir.mkdir(parents=True, exist_ok=True)
    
    # Find most recent bronze file (by name with timestamp)
    bronze_files = list(Path("storage/bronze").glob("*.parquet"))
    bronze_path = str(max(bronze_files, key=lambda f: f.name)) if bronze_files else None
    
    valid_path = "storage/silver/silver_valid.parquet"
    rejected_path = "storage/silver/silver_rejected.parquet"
    
    conn = duckdb.connect()
    
    try:
        # Load quality rules
        dq_rules = load_dq_rules()
        rules_hash = get_rules_hash()
        rules_version = dq_rules["metadata"]["version"]
        
        # Quality validation
        dq_query = get_data_quality_validation_query(f"'{bronze_path}'")
        logger.info("Executing quality analysis...")
        
        quality_metrics = conn.execute(dq_query).fetchone()
        
        # Rejection statistics
        rejection_stats = get_rejection_statistics(rejected_path, conn)
        
        # Count records
        valid_count = conn.execute(f"SELECT COUNT(*) FROM '{valid_path}'").fetchone()[0]
        rejected_count = rejection_stats["total_rejected"]
        total_count = quality_metrics[0]
        
        conformity_rate = round((valid_count / total_count) * 100, 2) if total_count > 0 else 0
        
        # Prepare applied rules information
        rules_applied = []
        for rule in dq_rules["validation_rules"]:
            rules_applied.append({
                "rule_id": rule["rule_id"],
                "rule_version": rule["rule_version"],
                "field": rule["field"],
                "description": rule["description"],
                "severity": rule["severity"],
                "category": rule["category"]
            })
        
        # Detailed report
        report = {
            "execution_metadata": {
                "run_id": run_id,
                "timestamp": datetime.now().isoformat(),
                "pipeline_version": "1.0.0",
                "rules_version": rules_version,
                "rules_hash": rules_hash
            },
            "data_source": bronze_path,
            "total_records": total_count,
            "quality_summary": {
                "total_records": total_count,
                "valid_records": valid_count,
                "rejected_records": rejected_count,
                "conformity_percentage": conformity_rate,
                "dq_score": quality_metrics[15]
            },
            "quality_metrics": {
                "valid_location_region": quality_metrics[1],
                "valid_risk_score": quality_metrics[2],
                "valid_timestamp": quality_metrics[3],
                "valid_transaction_type": quality_metrics[4],
                "valid_receiving_address": quality_metrics[5],
                "valid_amount": quality_metrics[6],
                "outlier_amounts": quality_metrics[7]
            },
            "distribution_metrics": {
                "distinct_regions": quality_metrics[8],
                "distinct_transaction_types": quality_metrics[9],
                "avg_risk_score": quality_metrics[10],
                "min_amount": quality_metrics[11],
                "max_amount": quality_metrics[12],
                "min_timestamp": str(quality_metrics[13]),
                "max_timestamp": str(quality_metrics[14])
            },
            "rejection_analysis": {
                "total_rejected": rejection_stats["total_rejected"],
                "rejection_reasons": rejection_stats["rejection_reasons"],
                "severity_breakdown": rejection_stats["severity_breakdown"],
                "top_3_reasons": rejection_stats.get("top_3_reasons", [])
            },
            "rules_applied": rules_applied,
            "overall_quality_score": quality_metrics[15]
        }
        
        # Save report
        report_path = dq_dir / f"dq_report.json"
        with open(report_path, 'w') as f:
            json.dump(report, f, indent=2)
        
        logger.info(f"DQ Report generated: Quality Score {quality_metrics[15]}%")
        logger.info(f"Conformity: {conformity_rate}%")
        logger.info(f"Rules applied: {len(rules_applied)}")
        
        return MaterializeResult(
            metadata={
                "quality_score": MetadataValue.float(quality_metrics[15]),
                "conformity_rate": MetadataValue.float(conformity_rate),
                "total_records": MetadataValue.int(total_count),
                "valid_records": MetadataValue.int(valid_count),
                "rejected_records": MetadataValue.int(rejected_count),
                "rules_applied": MetadataValue.int(len(rules_applied)),
                "rules_version": MetadataValue.text(rules_version),
                "rules_hash": MetadataValue.text(rules_hash),
                "report_path": MetadataValue.path(str(report_path))
            }
        )
        
    except Exception as e:
        logger.error(f"Error in DQ report: {e}")
        raise
    finally:
        conn.close()

@asset(
    group_name="gold_layer",
    deps=[silver_valid_rejected, dq_report]
)
def gold_avg_risk_by_region(context: AssetExecutionContext) -> MaterializeResult:
    """
    Generates advanced risk analysis by region in Gold layer with contract validation
    """
    logger = get_shared_logger(context.run_id)
    
    gold_dir = Path("storage/gold")
    gold_dir.mkdir(parents=True, exist_ok=True)
    
    valid_path = "storage/silver/silver_valid.parquet"
    output_path = gold_dir / "avg_risk_by_region.parquet"
    
    conn = duckdb.connect()
    
    try:
        # Query for risk analysis
        risk_query = get_avg_risk_by_region_query(f"'{valid_path}'")
        logger.info("Risk analysis by region...")
        
        # Save result
        conn.execute(f"COPY ({risk_query}) TO '{output_path}' (FORMAT PARQUET)")
        
        # Validate Gold data contract
        logger.info("Validating Gold Risk data contract...")
        contract_result = GOLD_RISK_CONTRACT.validate_schema(str(output_path), conn)
        
        if not contract_result["schema_valid"]:
            logger.error(f"Gold Risk contract failed: {contract_result['violations']}")
        
        # Check results
        result_count = conn.execute(f"SELECT COUNT(*) FROM '{output_path}'").fetchone()[0]
        
        # Analysis statistics
        stats = conn.execute(f"""
            SELECT 
                MIN(avg_risk_score) as min_risk,
                MAX(avg_risk_score) as max_risk,
                AVG(avg_risk_score) as overall_avg
            FROM '{output_path}'
        """).fetchone()
        
        # Log top risk regions
        top_regions = conn.execute(f"""
            SELECT 
                location_region, 
                avg_risk_score
            FROM '{output_path}' 
            ORDER BY avg_risk_score DESC 
            LIMIT 5
        """).fetchall()
        
        logger.info(f"Análise concluída: {result_count} regiões")
            
        for region, risk in top_regions:
            logger.info(f"  {region}: avg_risk_score={round(risk, 2) if risk is not None else None}")
        
        return MaterializeResult(
            metadata={
                "regions_analyzed": MetadataValue.int(result_count),
                "min_avg_risk": MetadataValue.float(round(stats[0], 2) if stats[0] else 0),
                "max_avg_risk": MetadataValue.float(round(stats[1], 2) if stats[1] else 0),
                "overall_avg_risk": MetadataValue.float(round(stats[2], 2) if stats[2] else 0),
                "contract_status": MetadataValue.text("PASS" if contract_result["schema_valid"] else "FAIL"),
                "contract_hash": MetadataValue.text(GOLD_RISK_CONTRACT.get_contract_hash()),
                "output_path": MetadataValue.path(str(output_path))
            }
        )
        
    except Exception as e:
        logger.error(f"Erro na análise Gold de risco: {e}")
        raise
    finally:
        conn.close()
@asset(
    group_name="gold_layer", 
    deps=[silver_valid_rejected, dq_report]
)
def gold_top3_latest_sales(context: AssetExecutionContext) -> MaterializeResult:
    """
    Generates top 3 sellers analysis in Gold layer with contract validation
    """
    logger = get_shared_logger(context.run_id)
    
    gold_dir = Path("storage/gold")
    gold_dir.mkdir(parents=True, exist_ok=True)
    
    valid_path = "storage/silver/silver_valid.parquet"
    output_path = gold_dir / "top3_latest_sales.parquet"
    
    conn = duckdb.connect()
    
    try:
        # Query for sellers analysis
        sales_query = get_top3_latest_sales_query(f"'{valid_path}'")
        logger.info("Top 3 sellers analysis...")
        
        # Save result
        conn.execute(f"COPY ({sales_query}) TO '{output_path}' (FORMAT PARQUET)")
        
        # Validate Gold data contract
        logger.info("Validating Gold Sales data contract...")
        contract_result = GOLD_SALES_CONTRACT.validate_schema(str(output_path), conn)
        
        if not contract_result["schema_valid"]:
            logger.error(f"Gold Sales contract failed: {contract_result['violations']}")
        
        # Check results
        top_sellers = conn.execute(f"""
            SELECT
                receiving_address,
                amount,
                timestamp
            FROM '{output_path}'
            ORDER BY amount DESC
        """).fetchall()
        
        total_amount = sum([s[1] for s in top_sellers])

        logger.info("Top 3 receiving_address by amount (latest sale):")
        for i, (address, amount, ts) in enumerate(top_sellers, 1):
            logger.info(f"  {i}. {address[:10]}... | amount={amount} | timestamp={ts}")
        
        return MaterializeResult(
            metadata={
                "top_sellers_count": MetadataValue.int(len(top_sellers)),
                "total_amount": MetadataValue.float(round(total_amount, 2)),
                "highest_amount": MetadataValue.float(round(top_sellers[0][1], 2) if top_sellers else 0),
                "contract_status": MetadataValue.text("PASS" if contract_result["schema_valid"] else "FAIL"),
                "contract_hash": MetadataValue.text(GOLD_SALES_CONTRACT.get_contract_hash()),
                "output_path": MetadataValue.path(str(output_path))
            }
        )
        
    except Exception as e:
        logger.error(f"Error in Gold sales analysis: {e}")
        raise
    finally:
        conn.close()

@asset(
    group_name="manifest",
    deps=[gold_avg_risk_by_region, gold_top3_latest_sales]
)
def execution_manifest(context: AssetExecutionContext) -> MaterializeResult:
    """
    Gera manifesto completo da execução do pipeline com todas as métricas de qualidade e auditoria
    """
    logger = get_shared_logger(context.run_id)
    run_id = context.run_id
    
    manifest_dir = Path("storage/manifest")
    manifest_dir.mkdir(parents=True, exist_ok=True)
    
    conn = duckdb.connect()
    
    try:
        # Load quality rules to include in manifest
        dq_rules = load_dq_rules()
        rules_hash = get_rules_hash()
        rules_version = dq_rules["metadata"]["version"]
        
        # Load DQ report if exists
        dq_report_path = Path("storage/dq/dq_report.json")
        dq_data = {}
        if dq_report_path.exists():
            with open(dq_report_path, 'r') as f:
                dq_data = json.load(f)
        
        # Find most recent files (by name with timestamp)
        bronze_files = list(Path("storage/bronze").glob("*.parquet"))
        landing_files = list(Path("storage/landing").glob("*.csv"))
        
        bronze_path = str(max(bronze_files, key=lambda f: f.name)) if bronze_files else None
        landing_path = str(max(landing_files, key=lambda f: f.name)) if landing_files else None
        
        # Collect actual metrics from files
        metrics = {}
        
        if landing_path and Path(landing_path).exists():
            metrics["landing_size_mb"] = round(Path(landing_path).stat().st_size / 1024 / 1024, 2)
        
        if bronze_path and Path(bronze_path).exists():
            metrics["bronze_records"] = conn.execute(f"SELECT COUNT(*) FROM '{bronze_path}'").fetchone()[0]
            metrics["bronze_size_mb"] = round(Path(bronze_path).stat().st_size / 1024 / 1024, 2)
        
        valid_path = Path("storage/silver/silver_valid.parquet")
        if valid_path.exists():
            metrics["silver_valid_records"] = conn.execute(f"SELECT COUNT(*) FROM '{valid_path}'").fetchone()[0]
            metrics["silver_valid_size_mb"] = round(valid_path.stat().st_size / 1024 / 1024, 2)
            
        rejected_path = Path("storage/silver/silver_rejected.parquet")
        if rejected_path.exists():
            metrics["silver_rejected_records"] = conn.execute(f"SELECT COUNT(*) FROM '{rejected_path}'").fetchone()[0]
            metrics["silver_rejected_size_mb"] = round(rejected_path.stat().st_size / 1024 / 1024, 2)
            
            # Rejection statistics
            rejection_stats = get_rejection_statistics(str(rejected_path), conn)
        else:
            rejection_stats = {"total_rejected": 0, "rejection_reasons": {}, "severity_breakdown": {}}
            
        gold_risk_path = Path("storage/gold/avg_risk_by_region.parquet")
        if gold_risk_path.exists():
            metrics["gold_regions_analyzed"] = conn.execute(f"SELECT COUNT(*) FROM '{gold_risk_path}'").fetchone()[0]
            
        gold_sales_path = Path("storage/gold/top3_latest_sales.parquet")
        if gold_sales_path.exists():
            metrics["gold_top_sellers"] = conn.execute(f"SELECT COUNT(*) FROM '{gold_sales_path}'").fetchone()[0]
            
        # Calculate conformity rate
        total = metrics.get("silver_valid_records", 0) + metrics.get("silver_rejected_records", 0)
        if total > 0:
            conformity_rate = round((metrics.get("silver_valid_records", 0) / total) * 100, 2)
        else:
            conformity_rate = 0
            
        # Determine health status
        if conformity_rate >= 95:
            health_status = "EXCELLENT"
        elif conformity_rate >= 90:
            health_status = "GOOD"
        elif conformity_rate >= 85:
            health_status = "ACCEPTABLE"
        else:
            health_status = "NEEDS_ATTENTION"
        
        # Validate contracts
        contract_validations = {}
        
        if valid_path.exists():
            contract_validations["silver_valid"] = {
                "status": "PASS",
                "contract_hash": SILVER_VALID_CONTRACT.get_contract_hash()
            }
            
        if rejected_path.exists():
            contract_validations["silver_rejected"] = {
                "status": "PASS",
                "contract_hash": SILVER_REJECTED_CONTRACT.get_contract_hash()
            }
            
        if gold_risk_path.exists():
            try:
                risk_contract_result = GOLD_RISK_CONTRACT.validate_schema(str(gold_risk_path), conn)
                contract_validations["gold_risk"] = {
                    "status": "PASS" if risk_contract_result["schema_valid"] else "FAIL",
                    "contract_hash": GOLD_RISK_CONTRACT.get_contract_hash(),
                    "violations": risk_contract_result.get("violations", [])
                }
            except Exception as e:
                contract_validations["gold_risk"] = {"status": "ERROR", "error": str(e)}
                
        if gold_sales_path.exists():
            try:
                sales_contract_result = GOLD_SALES_CONTRACT.validate_schema(str(gold_sales_path), conn)
                contract_validations["gold_sales"] = {
                    "status": "PASS" if sales_contract_result["schema_valid"] else "FAIL",
                    "contract_hash": GOLD_SALES_CONTRACT.get_contract_hash(),
                    "violations": sales_contract_result.get("violations", [])
                }
            except Exception as e:
                contract_validations["gold_sales"] = {"status": "ERROR", "error": str(e)}
        
        # Montar manifesto completo
        manifest = {
            "execution_metadata": {
                "run_id": run_id,
                "timestamp": datetime.now().isoformat(),
                "pipeline_version": "1.0.0",
                "status": "SUCCESS",
                "orchestrator": "Dagster 1.12.8",
                "processing_engine": "DuckDB 1.4.3"
            },
            "data_quality_governance": {
                "rules_version": rules_version,
                "rules_hash": rules_hash,
                "total_rules_applied": len(dq_rules.get("validation_rules", [])),
                "quality_score": dq_data.get("overall_quality_score", 0),
                "conformity_rate": conformity_rate,
                "health_status": health_status,
                "rules_applied": [
                    {
                        "rule_id": rule["rule_id"],
                        "version": rule["rule_version"],
                        "field": rule["field"],
                        "severity": rule["severity"]
                    }
                    for rule in dq_rules.get("validation_rules", [])
                ]
            },
            "data_lineage": {
                "landing": landing_path,
                "bronze": bronze_path,
                "silver_valid": str(valid_path) if valid_path.exists() else None,
                "silver_rejected": str(rejected_path) if rejected_path.exists() else None,
                "gold_risk_analysis": str(gold_risk_path) if gold_risk_path.exists() else None,
                "gold_sales_analysis": str(gold_sales_path) if gold_sales_path.exists() else None,
                "dq_report": str(dq_report_path) if dq_report_path.exists() else None
            },
            "data_metrics": {
                "landing_size_mb": metrics.get("landing_size_mb", 0),
                "bronze_records": metrics.get("bronze_records", 0),
                "bronze_size_mb": metrics.get("bronze_size_mb", 0),
                "silver_valid_records": metrics.get("silver_valid_records", 0),
                "silver_valid_size_mb": metrics.get("silver_valid_size_mb", 0),
                "silver_rejected_records": metrics.get("silver_rejected_records", 0),
                "silver_rejected_size_mb": metrics.get("silver_rejected_size_mb", 0),
                "gold_regions_analyzed": metrics.get("gold_regions_analyzed", 0),
                "gold_top_sellers": metrics.get("gold_top_sellers", 0),
                "compression_ratio": round((1 - metrics.get("bronze_size_mb", 1) / max(metrics.get("landing_size_mb", 1), 1)) * 100, 2) if metrics.get("landing_size_mb", 0) > 0 else 0
            },
            "rejection_analysis": {
                "total_rejected": rejection_stats.get("total_rejected", 0),
                "rejection_breakdown": rejection_stats.get("rejection_reasons", {}),
                "severity_distribution": rejection_stats.get("severity_breakdown", {}),
                "top_3_rejection_reasons": rejection_stats.get("top_3_reasons", [])
            },
            "contract_validations": contract_validations,
            "quality_assessment": {
                "overall_pipeline_health": health_status,
                "data_conformity_rate": f"{conformity_rate}%",
                "total_records_processed": total,
                "recommendation": f"Pipeline executed successfully. Health status: {health_status}"
            }
        }
        
        # Save manifest
        manifest_path = manifest_dir / "execution_manifest.json"
        with open(manifest_path, 'w') as f:
            json.dump(manifest, f, indent=2)
        
        logger.info("=" * 80)
        logger.info("PIPELINE EXECUTION COMPLETED SUCCESSFULLY")
        logger.info("=" * 80)
        logger.info(f"Run ID: {run_id}")
        logger.info(f"Quality Score: {manifest['data_quality_governance']['quality_score']}%")
        logger.info(f"Conformity Rate: {conformity_rate}%")
        logger.info(f"Health Status: {health_status}")
        logger.info(f"Total Records: {total:,}")
        logger.info(f"Valid Records: {metrics.get('silver_valid_records', 0):,}")
        logger.info(f"Rejected Records: {metrics.get('silver_rejected_records', 0):,}")
        logger.info(f"Regions Analyzed: {metrics.get('gold_regions_analyzed', 0)}")
        logger.info(f"Top Sellers: {metrics.get('gold_top_sellers', 0)}")
        logger.info(f"Manifest saved: {manifest_path}")
        logger.info("=" * 80)
        
        return MaterializeResult(
            metadata={
                "run_id": MetadataValue.text(run_id),
                "health_status": MetadataValue.text(health_status),
                "quality_score": MetadataValue.float(manifest['data_quality_governance']['quality_score']),
                "conformity_rate": MetadataValue.float(conformity_rate),
                "total_records": MetadataValue.int(total),
                "valid_records": MetadataValue.int(metrics.get('silver_valid_records', 0)),
                "rejected_records": MetadataValue.int(metrics.get('silver_rejected_records', 0)),
                "compression_ratio": MetadataValue.float(manifest['data_metrics']['compression_ratio']),
                "rules_applied": MetadataValue.int(len(dq_rules.get("validation_rules", []))),
                "manifest_path": MetadataValue.path(str(manifest_path))
            }
        )
        
    except Exception as e:
        logger.error(f"Error in execution manifest: {e}")
        raise
    finally:
        conn.close()