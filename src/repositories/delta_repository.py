from typing import Literal

import polars as pl
from delta.tables import DeltaTable
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import SparkSession

from src.interfaces.repository import IDeltaRepository


class DeltaRepository(IDeltaRepository):
    def __init__(self, spark: SparkSession, storage_path: str = "data/delta"):
        self.spark = spark
        self.storage_path = storage_path

    def _get_path(self, table: str) -> str:
        """
        Converte 'bronze_camara_deputados_despesas' em
        'data/delta/bronze/camara/deputados/despesas'
        """
        # No Delta, a estrutura hierárquica substitui o '_' por '/'
        path_structure = table.replace("_", "/")
        return f"{self.storage_path}/{path_structure}"

    def _to_spark(self, df: pl.DataFrame) -> SparkDataFrame:
        """Converte Polars DataFrame para Spark DataFrame via Arrow."""
        return self.spark.createDataFrame(df.to_pandas())

    def _to_polars(self, sdf: SparkDataFrame) -> pl.DataFrame:
        """Converte Spark DataFrame para Polars DataFrame."""
        return pl.from_pandas(sdf.toPandas())

    def read(self, table: str) -> pl.DataFrame:
        path = self._get_path(table)
        sdf = self.spark.read.format("delta").load(path)
        return self._to_polars(sdf)

    def query(self, sql: str) -> pl.DataFrame:
        sdf = self.spark.sql(sql)
        return self._to_polars(sdf)

    def write(
        self,
        df: pl.DataFrame,
        table: str,
        mode: Literal["append", "overwrite"] = "append",
    ) -> None:
        path = self._get_path(table)
        sdf = self._to_spark(df)

        sdf.write.format("delta").mode(mode).option("overwriteSchema", "true").save(
            path
        )

    def merge_into(self, df: pl.DataFrame, table: str, on: list[str]) -> None:
        path = self._get_path(table)
        new_data_sdf = self._to_spark(df)

        if not DeltaTable.isDeltaTable(self.spark, path):
            self.write(df, table)
            return

        target_table = DeltaTable.forPath(self.spark, path)

        # Constrói a condição de junção: "target.id = source.id AND ..."
        join_condition = " AND ".join([f"target.{col} = source.{col}" for col in on])

        target_table.alias("target").merge(
            new_data_sdf.alias("source"), join_condition
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    def time_travel(self, table: str, version: int) -> pl.DataFrame:
        path = self._get_path(table)
        sdf = self.spark.read.format("delta").option("versionAsOf", version).load(path)
        return self._to_polars(sdf)

    def history(self, table: str) -> pl.DataFrame:
        path = self._get_path(table)
        target_table = DeltaTable.forPath(self.spark, path)
        # Converte o histórico (lista de Rows) para Polars
        return pl.from_pandas(target_table.history().toPandas())

    def optimize(self, table: str, z_order_by: list[str] | None = None) -> None:
        path = self._get_path(table)
        optimize_query = f"OPTIMIZE delta.`{path}`"
        if z_order_by:
            z_order_cols = ", ".join(z_order_by)
            optimize_query += f" ZORDER BY ({z_order_cols})"

        self.spark.sql(optimize_query)

    def vacuum(self, table: str, retention_hours: int = 168) -> None:
        path = self._get_path(table)
        target_table = DeltaTable.forPath(self.spark, path)
        # O Delta requer configuração para vacuum menor que 168h, aqui respeitamos o padrão
        target_table.vacuum(retention_hours)
