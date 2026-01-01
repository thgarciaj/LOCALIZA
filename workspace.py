"""
Configuração principal do workspace Dagster
"""
from dagster import Definitions
import os
import sys
from pathlib import Path

# Adicionar o diretório raiz ao PYTHONPATH
root_dir = Path(__file__).parent
if str(root_dir) not in sys.path:
    sys.path.insert(0, str(root_dir))

# Importar definições do pipeline
from orchestration.definitions import defs

# Configurar variável de ambiente
os.environ.setdefault("DAGSTER_HOME", str(root_dir))

# Exportar definições
__all__ = ["defs"]