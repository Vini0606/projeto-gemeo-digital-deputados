from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

import polars as pl


@dataclass(frozen=True)
class ModelResult:
    """
    Objeto de Transferência de Dados (DTO) para resultados de modelos de DS.

    Attributes:
        name (str): Nome do modelo que gerou o resultado.
        metrics (dict[str, float]): Dicionário de métricas de performance (ex: RMSE, F1-Score).
        artifacts (dict[str, Any]): Objetos gerados (ex: caminhos de pesos, plots, metadados).
        timestamp (datetime): Momento exato da execução.
    """

    name: str
    metrics: dict[str, float]
    artifacts: dict[str, Any]
    timestamp: datetime = field(default_factory=datetime.now)


@runtime_checkable
class IModelRunner(Protocol):
    """
    Contrato Universal para Execução de Modelos (DIP/Strategy Pattern).

    Define como qualquer modelo dentro do ecossistema Gêmeo Digital deve se comportar,
    permitindo que o pipeline de treinamento ou inferência seja agnóstico à
    biblioteca utilizada (Scikit-Learn, PyTorch, Statsmodels, etc).
    """

    def run(self, df: pl.DataFrame) -> ModelResult:
        """
        Executa a lógica de inferência ou treinamento sobre um conjunto de dados.

        Args:
            df (pl.DataFrame): Conjunto de dados de entrada processado.

        Returns:
            ModelResult: Estrutura padronizada contendo predições, métricas e artefatos.
        """
        ...
