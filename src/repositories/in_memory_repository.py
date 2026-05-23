from datetime import datetime
from typing import Any, Literal

import polars as pl

from src.interfaces.repository import IDeltaRepository


class InMemoryRepository(IDeltaRepository):
    """
    Implementação volátil do repositório para testes e CI.
    Simula o comportamento do Delta Lake utilizando armazenamento em memória.
    """

    def __init__(self):
        # Armazena o estado atual: {nome_tabela: DataFrame}
        self._tables: dict[str, pl.DataFrame] = {}
        # Armazena o histórico: {nome_tabela: [v0, v1, v2...]}
        self._history: dict[str, list[dict[str, Any]]] = {}

    def read(self, table: str) -> pl.DataFrame:
        if table not in self._tables:
            raise FileNotFoundError(f"Tabela '{table}' não encontrada em memória.")
        return self._tables[table]

    def query(self, sql: str) -> pl.DataFrame:
        ctx = pl.SQLContext()
        for name, df in self._tables.items():
            ctx.register(name, df)
        return ctx.execute(sql).collect()

    def write(
        self,
        df: pl.DataFrame,
        table: str,
        mode: Literal["append", "overwrite"] = "append",
    ) -> None:
        # Lógica de escrita
        if mode == "overwrite" or table not in self._tables:
            self._tables[table] = df
        else:
            self._tables[table] = pl.concat([self._tables[table], df])

        self._add_to_history(table, "WRITE", mode)

    def merge_into(self, df: pl.DataFrame, table: str, on: list[str]) -> None:
        if table not in self._tables:
            self.write(df, table)
            return

        # Simulação de Upsert: Anti-join para remover os que serão atualizados + concat
        existing = self._tables[table]
        updated = existing.join(df, on=on, how="anti").extend(df)

        self._tables[table] = updated
        self._add_to_history(table, "MERGE", "upsert")

    def time_travel(self, table: str, version: int) -> pl.DataFrame:
        if table not in self._history or version >= len(self._history[table]):
            raise ValueError(f"Versão {version} inválida para a tabela '{table}'.")
        return self._history[table][version]["data"]

    def history(self, table: str) -> pl.DataFrame:
        if table not in self._history:
            return pl.DataFrame()

        # Remove a coluna 'data' para retornar apenas metadados do log
        log = [
            {k: v for k, v in entry.items() if k != "data"}
            for entry in self._history[table]
        ]
        return pl.DataFrame(log)

    def optimize(self, table: str, z_order_by: list[str] | None = None) -> None:
        """No-op: Em memória, os dados já estão 'compactados'."""
        print(f"[LOG] Optimize executado na tabela {table}")

    def vacuum(self, table: str, retention_hours: int = 168) -> None:
        """Simula a limpeza removendo versões antigas do histórico interno."""
        if table in self._history:
            # Em uma simulação simples, mantemos apenas a última versão
            self._history[table] = [self._history[table][-1]]
            print(f"[LOG] Vacuum executado: Histórico de {table} reduzido.")

    def _add_to_history(self, table: str, operation: str, mode: str) -> None:
        """Método privado para simular o commit no Transaction Log."""
        if table not in self._history:
            self._history[table] = []

        entry = {
            "version": len(self._history[table]),
            "timestamp": datetime.now(),
            "operation": operation,
            "mode": mode,
            "data": self._tables[table].clone(),  # Snapshot imutável
        }
        self._history[table].append(entry)
