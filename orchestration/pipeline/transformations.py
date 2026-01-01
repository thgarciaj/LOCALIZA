"""
SQL transformations for data pipeline
Validation queries dynamically generated from dq_rules.json
"""
import json
from pathlib import Path
from typing import Dict, Any


def _load_dq_rules() -> Dict[str, Any]:
    """Loads quality rules from JSON"""
    rules_path = Path(__file__).parent / "dq_rules.json"
    with open(rules_path, 'r') as f:
        return json.load(f)


def get_bronze_parquet_query(csv_table: str) -> str:
    """Converts CSV data to standardized Bronze structure"""
    return f"""
    SELECT 
        CAST(timestamp AS BIGINT) as timestamp,
        CAST(sending_address AS VARCHAR) as sending_address,
        CAST(receiving_address AS VARCHAR) as receiving_address,
        TRY_CAST(amount AS DOUBLE) as amount,
        CAST(transaction_type AS VARCHAR) as transaction_type,
        CAST(location_region AS VARCHAR) as location_region,
        CAST(ip_prefix AS VARCHAR) as ip_prefix,
        TRY_CAST(login_frequency AS DOUBLE) as login_frequency,
        TRY_CAST(session_duration AS DOUBLE) as session_duration,
        CAST(purchase_pattern AS VARCHAR) as purchase_pattern,
        CAST(age_group AS VARCHAR) as age_group,
        TRY_CAST(risk_score AS DOUBLE) as risk_score,
        CAST(anomaly AS VARCHAR) as anomaly
    FROM '{csv_table}'
    """

def get_data_quality_validation_query(table_name: str) -> str:
    """Professional query for comprehensive quality validations"""
    return f"""
    WITH data_quality_metrics AS (
        SELECT 
            COUNT(*) as total_records,
            COUNT(CASE WHEN location_region IS NOT NULL AND location_region != '' THEN 1 END) as valid_location_region,
            COUNT(CASE WHEN risk_score IS NOT NULL AND risk_score BETWEEN 0 AND 100 THEN 1 END) as valid_risk_score,
            COUNT(CASE WHEN timestamp IS NOT NULL THEN 1 END) as valid_timestamp,
            COUNT(CASE WHEN transaction_type IS NOT NULL AND transaction_type != '' THEN 1 END) as valid_transaction_type,
            COUNT(CASE WHEN receiving_address IS NOT NULL AND receiving_address != '' AND LENGTH(receiving_address) >= 20 THEN 1 END) as valid_receiving_address,
            COUNT(CASE WHEN amount IS NOT NULL AND amount >= 0 THEN 1 END) as valid_amount,
            COUNT(CASE WHEN amount IS NOT NULL AND amount > 1000000 THEN 1 END) as outlier_amounts,
            COUNT(DISTINCT location_region) as distinct_regions,
            COUNT(DISTINCT transaction_type) as distinct_transaction_types,
            AVG(risk_score) as avg_risk_score,
            MIN(amount) as min_amount,
            MAX(amount) as max_amount,
            MIN(timestamp) as min_timestamp,
            MAX(timestamp) as max_timestamp
        FROM {table_name}
    )
    SELECT 
        total_records,
        valid_location_region,
        valid_risk_score, 
        valid_timestamp,
        valid_transaction_type,
        valid_receiving_address,
        valid_amount,
        outlier_amounts,
        distinct_regions,
        distinct_transaction_types,
        ROUND(avg_risk_score, 2) as avg_risk_score,
        min_amount,
        max_amount,
        min_timestamp,
        max_timestamp,
        ROUND((valid_location_region + valid_risk_score + valid_timestamp + valid_transaction_type + valid_receiving_address + valid_amount) / (6.0 * total_records) * 100, 2) as overall_quality_score
    FROM data_quality_metrics
    """

def get_comprehensive_silver_valid_query(bronze_table: str) -> str:
    """
    Professional query for valid data with rigorous validations
    DYNAMICALLY GENERATED from dq_rules.json
    """
    rules = _load_dq_rules()
    
    # Build WHERE conditions from rules
    conditions = []
    for rule in rules["validation_rules"]:
        conditions.append(f"        {rule['sql_condition']}")
    
    where_clause = "\n        AND ".join(conditions)
    
    return f"""
    SELECT *,
        'valid' as record_status,
        CURRENT_TIMESTAMP as processed_at
    FROM {bronze_table}
    WHERE {where_clause}
    """

def get_comprehensive_silver_rejected_query(bronze_table: str, run_id: str = 'unknown') -> str:
    """
    Professional query for rejected data with detailed reasons and traceability
    DYNAMICALLY GENERATED from dq_rules.json
    """
    rules = _load_dq_rules()
    rejection_mappings = rules["rejection_mappings"]
    
    # Build CASE for reject_reason from rejection_mappings
    reject_reason_cases = []
    for reject_key, mapping in rejection_mappings.items():
        # Map reject_keys to their specific SQL conditions
        condition = _get_rejection_condition(reject_key)
        if condition:
            reject_reason_cases.append(f"            WHEN {condition} THEN '{reject_key}'")
    
    reject_reason_case = "\n".join(reject_reason_cases)
    
    # Build CASE for rule_violated from rules
    rule_violated_cases = []
    for rule in rules["validation_rules"]:
        rule_id = rule["rule_id"]
        field = rule["field"]
        
        # Generate violation conditions based on validation logic
        conditions = _get_rule_violation_conditions(rule)
        for cond in conditions:
            rule_violated_cases.append(f"            WHEN {cond} THEN '{rule_id}'")
    
    rule_violated_case = "\n".join(rule_violated_cases)
    
    # Build CASE for severity_level
    severity_cases = []
    for reject_key, mapping in rejection_mappings.items():
        condition = _get_rejection_condition(reject_key)
        if condition:
            severity = mapping["severity"]
            severity_cases.append(f"            WHEN {condition} THEN '{severity}'")
    
    severity_case = "\n".join(severity_cases)
    
    # Build WHERE NOT condition (all valid rules)
    valid_conditions = []
    for rule in rules["validation_rules"]:
        valid_conditions.append(f"        {rule['sql_condition']}")
    
    where_not_clause = "\n        AND ".join(valid_conditions)
    
    return f"""
    SELECT *,
        '{run_id}' as run_id,
        'rejected' as record_status,
        CURRENT_TIMESTAMP as processed_at,
        MD5(CONCAT(
            COALESCE(CAST(timestamp AS VARCHAR), ''),
            COALESCE(sending_address, ''),
            COALESCE(receiving_address, ''),
            COALESCE(CAST(amount AS VARCHAR), '')
        )) as record_hash,
        CASE 
{reject_reason_case}
            ELSE 'unknown_rejection_reason'
        END as reject_reason,
        
        CASE
{rule_violated_case}
            ELSE 'UNKNOWN'
        END as rule_violated,
        
        CASE
{severity_case}
            ELSE 'minor'
        END as severity_level
        
    FROM {bronze_table}
    WHERE NOT (
{where_not_clause}
    )
    """


def _get_rejection_condition(reject_key: str) -> str:
    """Maps reject_key to its specific SQL condition"""
    conditions_map = {
        "location_region_null": "location_region IS NULL",
        "location_region_empty": "location_region = ''",
        "location_region_too_short": "LENGTH(TRIM(location_region)) < 2",
        "risk_score_null": "risk_score IS NULL",
        "risk_score_out_of_range": "risk_score < 0 OR risk_score > 100",
        "timestamp_null": "timestamp IS NULL",
        "timestamp_too_old": "timestamp <= 946684800",
        "timestamp_future": "timestamp > EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)",
        "transaction_type_null": "transaction_type IS NULL",
        "transaction_type_empty": "transaction_type = ''",
        "transaction_type_invalid": "transaction_type NOT IN ('sale', 'purchase', 'transfer')",
        "receiving_address_null": "receiving_address IS NULL",
        "receiving_address_empty": "receiving_address = ''",
        "receiving_address_too_short": "LENGTH(receiving_address) < 20",
        "receiving_address_has_spaces": "receiving_address LIKE '% %'",
        "amount_null": "amount IS NULL",
        "amount_negative": "amount < 0",
        "amount_outlier_suspicious": "amount > 10000000"
    }
    return conditions_map.get(reject_key, "")


def _get_rule_violation_conditions(rule: Dict[str, Any]) -> list:
    """Generates violation conditions for a specific rule"""
    rule_id = rule["rule_id"]
    field = rule["field"]
    
    conditions = []
    
    if rule_id == "DQ001":  # location_region
        conditions.append("location_region IS NULL OR location_region = ''")
        conditions.append("LENGTH(TRIM(location_region)) < 2")
    elif rule_id == "DQ002":  # risk_score
        conditions.append("risk_score IS NULL")
        conditions.append("risk_score < 0 OR risk_score > 100")
    elif rule_id == "DQ003":  # timestamp
        conditions.append("timestamp IS NULL")
        conditions.append("timestamp <= 946684800 OR timestamp > EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)")
    elif rule_id == "DQ004":  # transaction_type
        conditions.append("transaction_type IS NULL OR transaction_type = ''")
        conditions.append("transaction_type NOT IN ('sale', 'purchase', 'transfer')")
    elif rule_id == "DQ005":  # receiving_address
        conditions.append("receiving_address IS NULL OR receiving_address = ''")
        conditions.append("LENGTH(receiving_address) < 20 OR receiving_address LIKE '% %'")
    elif rule_id == "DQ006":  # amount
        conditions.append("amount IS NULL")
        conditions.append("amount < 0 OR amount > 10000000")
    
    return conditions


def get_avg_risk_by_region_query(silver_table: str) -> str:
    """Challenge: list location_region by average risk_score (descending order)"""
    return f"""
    SELECT
        location_region,
        AVG(risk_score) AS avg_risk_score
    FROM {silver_table}
    WHERE record_status = 'valid'
    GROUP BY location_region
    ORDER BY avg_risk_score DESC
    """
    
def get_top3_latest_sales_query(silver_table: str) -> str:
    """Challenge: top 3 receiving_address by amount, considering only the latest sale per address"""
    return f"""
    WITH latest_sale_per_address AS (
        SELECT
            receiving_address,
            amount,
            timestamp,
            ROW_NUMBER() OVER (
                PARTITION BY receiving_address
                ORDER BY timestamp DESC
            ) AS rn
        FROM {silver_table}
        WHERE record_status = 'valid'
          AND transaction_type = 'sale'
    )
    SELECT
        receiving_address,
        amount,
        timestamp
    FROM latest_sale_per_address
    WHERE rn = 1
    ORDER BY amount DESC
    LIMIT 3
    """
