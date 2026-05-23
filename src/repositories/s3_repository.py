from typing import Literal

import polars as pl

from src.interfaces.repository import IDeltaRepository


class S3Repository(IDeltaRepository):
    """
    Implementação para persistência em Amazon S3 com integração via AWS Athena.

    Esta classe segue o contrato IDeltaRepository para garantir que a migração
    para a nuvem seja transparente para o restante da aplicação.
    """

    def __init__(self, bucket: str, region: str = "us-east-1"):
        self.bucket = bucket
        self.region = region
        # Futuramente: self.session = boto3.Session(...)

    def read(self, table: str) -> pl.DataFrame:
        """Lê arquivos Parquet/Delta diretamente do S3 via Polars ou Athena."""
        raise NotImplementedError(
            "S3Repository.read requer implementação com boto3/s3fs."
        )

    def query(self, sql: str) -> pl.DataFrame:
        """Executa consultas SQL distribuídas utilizando o Amazon Athena."""
        raise NotImplementedError(
            "S3Repository.query requer integração com AWS Athena."
        )

    def write(
        self,
        df: pl.DataFrame,
        table: str,
        mode: Literal["append", "overwrite"] = "append",
    ) -> None:
        """Persiste dados no S3 em formato Delta/Parquet."""
        raise NotImplementedError(
            "S3Repository.write requer implementação de upload para S3."
        )

    def merge_into(self, df: pl.DataFrame, table: str, on: list[str]) -> None:
        """Realiza Upsert no S3 utilizando transações Delta ou lógica de staging."""
        raise NotImplementedError(
            "S3Repository.merge_into não implementado para nuvem."
        )

    def time_travel(self, table: str, version: int) -> pl.DataFrame:
        """Acessa versões históricas no S3 via Delta Log."""
        raise NotImplementedError("Time Travel no S3 requer motor Delta Lake ativo.")

    def history(self, table: str) -> pl.DataFrame:
        """Recupera metadados de auditoria do S3."""
        raise NotImplementedError("Histórico de transações S3 não disponível.")

    def optimize(self, table: str, z_order_by: list[str] | None = None) -> None:
        """Dispara comandos de manutenção no AWS Glue/Athena."""
        raise NotImplementedError("Otimização de storage em nuvem não configurada.")

    def vacuum(self, table: str, retention_hours: int = 168) -> None:
        """Limpeza física de objetos antigos no S3."""
        raise NotImplementedError(
            "Vacuum em S3 requer políticas de ciclo de vida ou Delta."
        )
