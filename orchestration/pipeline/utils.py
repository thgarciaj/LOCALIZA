"""
Pipeline utilities
"""
import os
import json
import uuid
import logging
from datetime import datetime
from typing import Dict, Any
from pathlib import Path

# Global cache for log file name (shared between processes via logger name)
_LOG_FILE_CACHE = {}


def generate_run_id() -> str:
    """Generates a unique ID for pipeline execution"""
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    suffix = str(uuid.uuid4())[:8]
    return f"{timestamp}_{suffix}"


def generate_timestamp_suffix() -> str:
    """
    Generates consistent timestamp suffix for pipeline files.
    Format: YYYYMMDD_HHMMSS
    Used in: Bronze, Silver, Gold, etc.
    """
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def get_shared_logger(run_id: str) -> logging.Logger:
    """
    Returns shared logger by run_id (THREAD-SAFE).
    All Dagster subprocesses will use the same log file.
    """
    logger_name = f'pipeline_{run_id}'
    logger = logging.getLogger(logger_name)
    
    # If already configured, return (avoid duplication)
    if logger.handlers:
        return logger
    
    logger.setLevel(logging.INFO)
    logger.propagate = False
    
    # Technical and direct format
    log_format = logging.Formatter(
        f'%(asctime)s | %(levelname)-8s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(log_format)
    logger.addHandler(console_handler)
    
    # File handler - name with timestamp based on existing or new file
    log_dir = Path('storage/logs')
    log_dir.mkdir(parents=True, exist_ok=True)
    
    # Find existing file with same run_id (if another process already created it)
    existing_files = list(log_dir.glob(f'pipeline_*.log'))
    file_path = None
    
    # If recent file exists (last 5 seconds), use it
    for f in existing_files:
        age = datetime.now().timestamp() - f.stat().st_mtime
        if age < 5:  # File created in last 5 seconds
            file_path = f
            break
    
    # If not found, create new with current timestamp
    if not file_path:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        file_path = log_dir / f'pipeline_{timestamp}.log'
    
    # FileHandler with 'a' mode (append) for multiple processes
    file_handler = logging.FileHandler(str(file_path), mode='a', encoding='utf-8')
    file_handler.setFormatter(log_format)
    logger.addHandler(file_handler)
    
    # Initial log (only if new file)
    if file_path.stat().st_size == 0:
        logger.info("=" * 80)
        logger.info(f"Pipeline Execution | RUN_ID: {run_id}")
        logger.info("=" * 80)
    
    return logger


def ensure_directories(paths: Dict[str, str]) -> None:
    """Creates necessary directories if they don't exist"""
    for path in paths.values():
        os.makedirs(path, exist_ok=True)


def save_manifest(run_id: str, data: Dict[str, Any], output_path: str = "outputs") -> str:
    """Saves execution manifest"""
    os.makedirs(output_path, exist_ok=True)
    
    manifest = {
        "run_id": run_id,
        "execution_time": datetime.utcnow().isoformat() + "Z",
        **data
    }
    
    manifest_path = os.path.join(output_path, "run_manifest.json")
    
    with open(manifest_path, 'w', encoding='utf-8') as f:
        json.dump(manifest, f, indent=2, ensure_ascii=False)
    
    return manifest_path


def get_file_stats(file_path: str) -> Dict[str, Any]:
    """Obter estatísticas de um arquivo"""
    if not os.path.exists(file_path):
        return {"exists": False}
    
    stat = os.stat(file_path)
    return {
        "exists": True,
        "size_bytes": stat.st_size,
        "modified_time": datetime.fromtimestamp(stat.st_mtime).isoformat()
    }