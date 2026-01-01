"""
Data Contract Validation Module
Ensures data quality and schema compliance between pipeline layers
"""
import json
import hashlib
from typing import Dict, List, Any, Optional
from pathlib import Path
import duckdb


class DataContractViolation(Exception):
    """Raised when data contract validation fails"""
    pass


class DataContract:
    """
    Data Contract validator for ensuring schema and quality compliance
    between pipeline layers (Silver → Gold)
    """
    
    def __init__(self, contract_name: str, schema_definition: Dict[str, Any]):
        self.contract_name = contract_name
        self.schema_definition = schema_definition
        self.validation_results = []
        
    def validate_schema(self, table_path: str, conn: Optional[duckdb.DuckDBPyConnection] = None) -> Dict[str, Any]:
        """
        Validate that table schema matches contract definition
        
        Args:
            table_path: Path to parquet file
            conn: Optional DuckDB connection (creates new if None)
            
        Returns:
            Dictionary with validation results
            
        Raises:
            DataContractViolation: If critical schema violations found
        """
        should_close = False
        if conn is None:
            conn = duckdb.connect()
            should_close = True
            
        try:
            # Check if file exists
            if not Path(table_path).exists():
                raise DataContractViolation(f"Table file not found: {table_path}")
            
            # Get actual schema from parquet
            schema_query = f"DESCRIBE SELECT * FROM '{table_path}'"
            actual_schema = conn.execute(schema_query).fetchall()
            
            actual_columns = {row[0]: row[1] for row in actual_schema}
            expected_columns = self.schema_definition.get("columns", {})
            
            violations = []
            warnings = []
            
            # Check required columns
            for col_name, col_spec in expected_columns.items():
                if col_name not in actual_columns:
                    if col_spec.get("required", True):
                        violations.append(f"Missing required column: {col_name}")
                    else:
                        warnings.append(f"Missing optional column: {col_name}")
                    continue
                
                # Check data type compatibility
                actual_type = actual_columns[col_name].upper()
                expected_type = col_spec.get("type", "").upper()
                
                if not self._types_compatible(actual_type, expected_type):
                    violations.append(
                        f"Type mismatch for {col_name}: expected {expected_type}, got {actual_type}"
                    )
            
            # Check for unexpected columns (if strict mode)
            if self.schema_definition.get("strict", False):
                for col_name in actual_columns:
                    if col_name not in expected_columns:
                        warnings.append(f"Unexpected column found: {col_name}")
            
            # Validate data constraints
            constraint_violations = self._validate_constraints(table_path, conn)
            violations.extend(constraint_violations)
            
            # Build result
            result = {
                "contract_name": self.contract_name,
                "table_path": table_path,
                "schema_valid": len(violations) == 0,
                "violations": violations,
                "warnings": warnings,
                "columns_checked": len(expected_columns),
                "columns_matched": len(expected_columns) - len([v for v in violations if "Missing" in v])
            }
            
            # Fail fast if critical violations found
            if violations and self.schema_definition.get("fail_on_violation", True):
                violation_msg = "\n".join(violations)
                raise DataContractViolation(
                    f"Data contract '{self.contract_name}' validation failed:\n{violation_msg}"
                )
            
            return result
            
        finally:
            if should_close:
                conn.close()
    
    def _types_compatible(self, actual_type: str, expected_type: str) -> bool:
        """Check if actual type is compatible with expected type"""
        # Normalize types
        type_mappings = {
            "BIGINT": ["BIGINT", "INTEGER", "INT"],
            "DOUBLE": ["DOUBLE", "FLOAT", "REAL", "DECIMAL"],
            "VARCHAR": ["VARCHAR", "TEXT", "STRING"],
            "TIMESTAMP": ["TIMESTAMP", "DATETIME"],
            "BOOLEAN": ["BOOLEAN", "BOOL"]
        }
        
        for base_type, compatible_types in type_mappings.items():
            if expected_type in compatible_types and actual_type in compatible_types:
                return True
        
        return actual_type == expected_type
    
    def _validate_constraints(self, table_path: str, conn: duckdb.DuckDBPyConnection) -> List[str]:
        """Validate data constraints defined in contract"""
        violations = []
        constraints = self.schema_definition.get("constraints", {})
        
        # Check nullability
        if "not_null_columns" in constraints:
            for col in constraints["not_null_columns"]:
                null_count = conn.execute(
                    f"SELECT COUNT(*) FROM '{table_path}' WHERE {col} IS NULL"
                ).fetchone()[0]
                
                if null_count > 0:
                    violations.append(f"Column {col} has {null_count} NULL values (NOT NULL constraint)")
        
        # Check unique constraints
        if "unique_columns" in constraints:
            for col in constraints["unique_columns"]:
                duplicate_query = f"""
                    SELECT COUNT(*) FROM (
                        SELECT {col}, COUNT(*) as cnt 
                        FROM '{table_path}' 
                        WHERE {col} IS NOT NULL
                        GROUP BY {col} 
                        HAVING COUNT(*) > 1
                    )
                """
                duplicate_count = conn.execute(duplicate_query).fetchone()[0]
                
                if duplicate_count > 0:
                    violations.append(f"Column {col} has {duplicate_count} duplicate values (UNIQUE constraint)")
        
        # Check row count minimum
        if "min_rows" in constraints:
            row_count = conn.execute(f"SELECT COUNT(*) FROM '{table_path}'").fetchone()[0]
            min_rows = constraints["min_rows"]
            
            if row_count < min_rows:
                violations.append(f"Table has {row_count} rows, minimum required is {min_rows}")
        
        return violations
    
    def get_contract_hash(self) -> str:
        """Generate SHA256 hash of contract definition for versioning"""
        contract_str = json.dumps(self.schema_definition, sort_keys=True)
        return hashlib.sha256(contract_str.encode()).hexdigest()[:16]


# Predefined contracts for the pipeline
SILVER_VALID_CONTRACT = DataContract(
    contract_name="silver_valid",
    schema_definition={
        "columns": {
            "timestamp": {"type": "BIGINT", "required": True},
            "sending_address": {"type": "VARCHAR", "required": True},
            "receiving_address": {"type": "VARCHAR", "required": True},
            "amount": {"type": "DOUBLE", "required": True},
            "transaction_type": {"type": "VARCHAR", "required": True},
            "location_region": {"type": "VARCHAR", "required": True},
            "risk_score": {"type": "DOUBLE", "required": True},
            "record_status": {"type": "VARCHAR", "required": True},
        },
        "constraints": {
            "not_null_columns": ["timestamp", "location_region", "risk_score", "transaction_type", "receiving_address", "amount"],
            "min_rows": 1
        },
        "strict": False,
        "fail_on_violation": True
    }
)

SILVER_REJECTED_CONTRACT = DataContract(
    contract_name="silver_rejected",
    schema_definition={
        "columns": {
            "reject_reason": {"type": "VARCHAR", "required": True},
            "severity_level": {"type": "VARCHAR", "required": True},
            "record_status": {"type": "VARCHAR", "required": True}
        },
        "constraints": {
            "not_null_columns": ["reject_reason", "severity_level"],
            "min_rows": 0  # Pode não ter rejeitados
        },
        "strict": False,
        "fail_on_violation": False  # Warnings only for rejected data
    }
)

GOLD_RISK_CONTRACT = DataContract(
    contract_name="gold_avg_risk_by_region",
    schema_definition={
        "columns": {
            "location_region": {"type": "VARCHAR", "required": True},
            "avg_risk_score": {"type": "DOUBLE", "required": True}
        },
        "constraints": {
            "not_null_columns": ["location_region"],
            "unique_columns": ["location_region"],
            "min_rows": 1
        },
        "strict": True,
        "fail_on_violation": True
    }
)

GOLD_SALES_CONTRACT = DataContract(
    contract_name="gold_top3_latest_sales",
    schema_definition={
        "columns": {
            "receiving_address": {"type": "VARCHAR", "required": True},
            "amount": {"type": "DOUBLE", "required": True},
            "timestamp": {"type": "BIGINT", "required": True}
        },
        "constraints": {
            "not_null_columns": ["receiving_address", "amount", "timestamp"],
            "min_rows": 1
        },
        "strict": True,
        "fail_on_violation": True
    }
)


def load_dq_rules() -> Dict[str, Any]:
    """Load data quality rules from JSON file"""
    rules_path = Path(__file__).parent / "dq_rules.json"
    
    if not rules_path.exists():
        raise FileNotFoundError(f"DQ rules file not found: {rules_path}")
    
    with open(rules_path, 'r') as f:
        return json.load(f)


def get_rules_hash() -> str:
    """Get hash of DQ rules for versioning"""
    rules = load_dq_rules()
    rules_str = json.dumps(rules, sort_keys=True)
    return hashlib.sha256(rules_str.encode()).hexdigest()[:16]


def get_rejection_statistics(rejected_path: str, conn: Optional[duckdb.DuckDBPyConnection] = None) -> Dict[str, Any]:
    """
    Analyze rejection patterns and generate statistics
    
    Args:
        rejected_path: Path to rejected records parquet
        conn: Optional DuckDB connection
        
    Returns:
        Dictionary with rejection statistics
    """
    should_close = False
    if conn is None:
        conn = duckdb.connect()
        should_close = True
    
    try:
        if not Path(rejected_path).exists():
            return {
                "total_rejected": 0,
                "rejection_reasons": {},
                "severity_breakdown": {}
            }
        
        # Count by rejection reason
        reason_query = f"""
            SELECT 
                reject_reason,
                COUNT(*) as count,
                ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) as percentage
            FROM '{rejected_path}'
            GROUP BY reject_reason
            ORDER BY count DESC
        """
        
        rejection_reasons = {}
        for row in conn.execute(reason_query).fetchall():
            rejection_reasons[row[0]] = {
                "count": row[1],
                "percentage": row[2]
            }
        
        # Count by severity
        severity_query = f"""
            SELECT 
                severity_level,
                COUNT(*) as count
            FROM '{rejected_path}'
            GROUP BY severity_level
        """
        
        severity_breakdown = {}
        for row in conn.execute(severity_query).fetchall():
            severity_breakdown[row[0]] = row[1]
        
        total_rejected = conn.execute(f"SELECT COUNT(*) FROM '{rejected_path}'").fetchone()[0]
        
        return {
            "total_rejected": total_rejected,
            "rejection_reasons": rejection_reasons,
            "severity_breakdown": severity_breakdown,
            "top_3_reasons": list(rejection_reasons.keys())[:3]
        }
        
    finally:
        if should_close:
            conn.close()
