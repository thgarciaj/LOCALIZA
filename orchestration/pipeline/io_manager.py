"""
IO Manager para gerenciar caminhos de arquivos no pipeline
"""
import os
import pandas as pd
from typing import Dict, Any
from dagster import IOManager, OutputContext, InputContext


class ParquetIOManager(IOManager):
    """IO Manager para arquivos Parquet"""
    
    def __init__(self, base_path: str = "data"):
        self.base_path = base_path
    
    def _get_path(self, context) -> str:
        """Constrói o caminho do arquivo baseado no contexto"""
        # Usar nome do asset como subpasta
        asset_name = context.asset_key.path[-1]
        
        # Mapear assets para suas pastas correspondentes
        asset_to_folder = {
            "bronze_parquet": "bronze",
            "silver_valid_data": "silver/valid", 
            "silver_rejected_data": "silver/rejected",
            "gold_avg_risk_by_region": "gold/avg_risk_by_region",
            "gold_top3_latest_sales": "gold/top3_latest_sales_by_amount"
        }
        
        folder = asset_to_folder.get(asset_name, asset_name)
        return os.path.join(self.base_path, folder, "data.parquet")
    
    def handle_output(self, context: OutputContext, obj):
        """Salva dados como Parquet"""
        path = self._get_path(context)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        
        if isinstance(obj, pd.DataFrame):
            obj.to_parquet(path, index=False)
            context.log.info(f"Salvou {len(obj)} registros em {path}")
        else:
            raise ValueError(f"Tipo não suportado: {type(obj)}")
    
    def load_input(self, context: InputContext):
        """Carrega dados do Parquet"""
        path = self._get_path(context)
        
        if not os.path.exists(path):
            raise FileNotFoundError(f"Arquivo não encontrado: {path}")
        
        df = pd.read_parquet(path)
        context.log.info(f"Carregou {len(df)} registros de {path}")
        return df


class CSVIOManager(IOManager):
    """IO Manager para arquivos CSV"""
    
    def __init__(self, base_path: str = "data"):
        self.base_path = base_path
    
    def _get_path(self, context, extension: str = ".csv") -> str:
        """Constrói o caminho do arquivo CSV"""
        asset_name = context.asset_key.path[-1]
        return os.path.join(self.base_path, "landing", f"{asset_name}{extension}")
    
    def handle_output(self, context: OutputContext, obj):
        """Salva dados como CSV"""
        if isinstance(obj, str):
            # Se for uma string, assume que é o path do arquivo
            context.log.info(f"CSV salvo em: {obj}")
            return
        
        path = self._get_path(context)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        
        if isinstance(obj, pd.DataFrame):
            obj.to_csv(path, index=False)
            context.log.info(f"Salvou {len(obj)} registros em {path}")
        else:
            raise ValueError(f"Tipo não suportado: {type(obj)}")
    
    def load_input(self, context: InputContext):
        """Carrega dados do CSV"""
        path = self._get_path(context)
        
        if not os.path.exists(path):
            raise FileNotFoundError(f"Arquivo não encontrado: {path}")
        
        df = pd.read_csv(path)
        context.log.info(f"Carregou {len(df)} registros de {path}")
        return df