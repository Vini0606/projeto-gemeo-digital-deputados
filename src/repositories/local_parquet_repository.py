from datetime import datetime
from pathlib import Path
from typing import Literal

import duckdb
import polars as pl

from src.interfaces.repository import IDeltaRepository


class LocalParquetRepository(IDeltaRepository):
    def __init__(self, base_path: str = "data/storage"):
        self.base_path = Path(base_path)
        # Garantimos a criação da raiz, mas as subpastas serão criadas sob demanda
        self.base_path.mkdir(parents=True, exist_ok=True)
        self.conn = duckdb.connect(database=":memory:")

    def _get_path(self, table: str) -> Path:
        """
        Converte 'bronze_camara_deputados_despesas' em
        'data/storage/bronze/camara/deputados/despesas.parquet'
        """
        parts = table.split("_")

        # O último termo vira o arquivo, os anteriores viram pastas
        subfolders = Path(*parts[:-1])
        filename = f"{parts[-1]}.parquet"

        target_dir = self.base_path / subfolders

        # Criamos a hierarquia caso não exista (ex: camara/deputados/)
        target_dir.mkdir(parents=True, exist_ok=True)

        return target_dir / filename

    def read(self, table: str) -> pl.DataFrame:
        path = self._get_path(table)
        if not path.exists():
            raise FileNotFoundError(f"Tabela '{table}' não encontrada em {path}")
        return pl.read_parquet(path)

    def query(self, sql: str) -> pl.DataFrame:
        """
        Executa SQL via DuckDB.
        O DuckDB consegue ler arquivos Parquet diretamente na query.
        """
        # Exemplo: SELECT * FROM 'data/storage/users.parquet'
        return self.conn.execute(sql).pl()

    def write(
        self,
        df: pl.DataFrame,
        table: str,
        mode: Literal["append", "overwrite"] = "append",
    ) -> None:
        path = self._get_path(table)

        if mode == "append" and path.exists():
            existing_df = pl.read_parquet(path)
            df = pl.concat([existing_df, df])

        df.write_parquet(path)

    def merge_into(self, df: pl.DataFrame, table: str, on: list[str]) -> None:
        path = self._get_path(table)
        if not path.exists():
            self.write(df, table)
            return

        existing_df = pl.read_parquet(path)

        # --- ALINHAMENTO DE ESQUEMA ROBUSTO ---
        for col in df.columns:
            if col in existing_df.columns:
                target_type = df.schema[col]
                current_type = existing_df.schema[col]

                if current_type != target_type:
                    # Se houver Struct ou List envolvido, serializamos para String (JSON)
                    if any(
                        isinstance(t, (pl.Struct, pl.List))
                        for t in [current_type, target_type]
                    ):
                        if isinstance(current_type, pl.Struct):
                            existing_df = existing_df.with_columns(
                                pl.col(col).struct.json_encode()
                            )
                        else:
                            existing_df = existing_df.with_columns(
                                pl.col(col).cast(pl.String)
                            )

                        if isinstance(target_type, pl.Struct):
                            df = df.with_columns(pl.col(col).struct.json_encode())
                        else:
                            df = df.with_columns(pl.col(col).cast(pl.String))

                    # Promoção simples de Null para o tipo populado
                    elif current_type == pl.Null:
                        existing_df = existing_df.with_columns(
                            pl.col(col).cast(target_type)
                        )
                    elif target_type == pl.Null:
                        df = df.with_columns(pl.col(col).cast(current_type))

                    # Último recurso: Tudo vira String
                    else:
                        existing_df = existing_df.with_columns(
                            pl.col(col).cast(pl.String)
                        )
                        df = df.with_columns(pl.col(col).cast(pl.String))

        # Anti-join para evitar duplicatas e extend para novos dados
        updated_df = existing_df.join(df, on=on, how="anti").extend(df)
        updated_df.write_parquet(path)

    def time_travel(self, table: str, version: int) -> pl.DataFrame:
        """
        No Parquet puro não há histórico nativo.
        Para suportar o contrato, lançamos um erro informativo.
        """
        raise NotImplementedError(
            "Time Travel requer Delta Lake. LocalParquetRepository não suporta versões."
        )

    def history(self, table: str) -> pl.DataFrame:
        """Retorna metadados básicos do arquivo físico."""
        path = self._get_path(table)
        if not path.exists():
            return pl.DataFrame()

        stats = path.stat()
        return pl.DataFrame(
            {
                "table": [table],
                "last_modified": [datetime.fromtimestamp(stats.st_mtime)],
                "size_kb": [stats.st_size / 1024],
            }
        )

    def optimize(self, table: str, z_order_by: list[str] | None = None) -> None:
        """Em Parquet local, apenas re-escrevemos o arquivo para garantir compactação."""
        df = self.read(table)
        self.write(df, table, mode="overwrite")

    def vacuum(self, table: str, retention_hours: int = 168) -> None:
        """Para Parquet local, o vacuum não se aplica como no Delta."""
        pass
