from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class PartidoConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar legendas partidárias e seus quadros.
    """

    def fetch_raw(self, partido_id: int) -> dict[str, Any]:
        # 1. Dados Básicos do Partido
        with time_it(f"Perfil Partido {partido_id}"):
            data = self._get(f"/partidos/{partido_id}")["dados"]

        # 2. Deep Fetch de Sub-recursos (Membros e Líderes)
        with time_it(f"Sub-recursos do Partido {partido_id}"):
            # Capturamos a lista de filiados atuais na Câmara
            data["membros"] = self._get(f"/partidos/{partido_id}/membros")["dados"]

            # Novo: Capturamos quem exerce cargos de liderança no partido
            data["lideres"] = self._get(f"/partidos/{partido_id}/lideres")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        # Ordenação por sigla para facilitar o acompanhamento no log
        params.setdefault("itens", 100)
        params.setdefault("ordem", "ASC")
        params.setdefault("ordenarPor", "sigla")

        for page in self._paginate("/partidos", params=params):
            for part_resumo in page:
                yield self.fetch_raw(part_resumo["id"])
