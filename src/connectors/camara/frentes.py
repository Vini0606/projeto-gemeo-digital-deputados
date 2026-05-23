from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class FrenteConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar frentes parlamentares e seus membros.
    """

    def fetch_raw(self, frente_id: int) -> dict[str, Any]:
        # 1. Dados Básicos da Frente
        with time_it(f"Perfil Frente {frente_id}"):
            data = self._get(f"/frentes/{frente_id}")["dados"]

        # 2. Deep Fetch de Membros (Deputados que compõem a frente)
        with time_it(f"Membros da Frente {frente_id}"):
            # Capturamos todos os deputados que assinaram a frente
            data["membros"] = self._get(f"/frentes/{frente_id}/membros")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        # Lista as frentes vinculadas a uma legislatura
        params.setdefault("itens", 100)

        for page in self._paginate("/frentes", params=params):
            for frente_resumo in page:
                yield self.fetch_raw(frente_resumo["id"])
