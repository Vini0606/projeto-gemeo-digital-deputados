from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class LegislaturaConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar os marcos temporais, Mesa e Líderes das Legislaturas.
    """

    def fetch_raw(self, legislatura_id: int) -> dict[str, Any]:
        # 1. Perfil Básico
        with time_it(f"Perfil Legislatura {legislatura_id}"):
            data = self._get(f"/legislaturas/{legislatura_id}")["dados"]

        # 2. Deep Fetch de Comando (Mesa e Lideranças do período)
        with time_it(f"Estrutura de Poder Legislatura {legislatura_id}"):
            # Líderes da legislatura (pode ser uma lista longa)
            data["lideres"] = self._get(f"/legislaturas/{legislatura_id}/lideres")[
                "dados"
            ]

            # Membros da Mesa Diretora (Presidente, Vice, Secretários)
            data["mesa"] = self._get(f"/legislaturas/{legislatura_id}/mesa")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        params.setdefault("itens", 100)
        params.setdefault("ordem", "DESC")

        for page in self._paginate("/legislaturas", params=params):
            for leg_resumo in page:
                yield self.fetch_raw(leg_resumo["id"])
