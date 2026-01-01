"""
Configuration script for pipeline execution via Dagster
"""
import os
import sys
from pathlib import Path

# Add root directory to Python path
root_dir = Path(__file__).parent
sys.path.append(str(root_dir))

# Configure DAGSTER_HOME to current directory
os.environ["DAGSTER_HOME"] = str(root_dir)

# Import definitions
from orchestration.definitions import defs

if __name__ == "__main__":
    # This script can be used to execute pipeline directly
    print("To execute pipeline, use:")
    print("dagster job execute -j etl_job")
    print("")
    print("To visualize in Dagster UI:")
    print("dagster dev")