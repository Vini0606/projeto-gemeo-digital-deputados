from typing import Protocol, runtime_checkable

import polars as pl


@runtime_checkable
class IConnector(Protocol):
    """
    Contrato fundamental para conectores de dados (DIP - Dependency Inversion Principle).

    Esta interface define como o sistema deve interagir com fontes de dados externas,
    garantindo que a lógica de extração (raw) esteja isolada da lógica de
    processamento e negócio.
    """

    def fetch_raw(self, entity_id: str) -> pl.DataFrame:
        """
        Coleta dados brutos de uma entidade específica (ex: ID de um deputado).

        Args:
            entity_id: O identificador único da entidade na fonte de origem.

        Returns:
            pl.DataFrame: Um DataFrame do Polars contendo os dados brutos extraídos.
        """
        ...

    def fetch_all(self) -> pl.DataFrame:
        """
        Coleta os dados brutos de todas as entidades disponíveis na fonte.

        Returns:
            pl.DataFrame: Um DataFrame do Polars consolidando a extração em massa.
        """
        ...
