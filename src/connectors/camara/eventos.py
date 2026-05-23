from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class EventoConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar sessões, audiências e reuniões.
    """

    def fetch_raw(self, evento_id: int) -> dict[str, Any]:
        # 1. Dados Mestres
        with time_it(f"Perfil Evento {evento_id}"):
            data = self._get(f"/eventos/{evento_id}")["dados"]

        # 2. Deep Fetch de Sub-recursos (Presenças, Pauta e Votações)
        with time_it(f"Sub-recursos Evento {evento_id}"):
            # Captura presenças (deputados), pauta e votações internas
            data["deputados"] = self._get(f"/eventos/{evento_id}/deputados")["dados"]
            data["pauta"] = self._get(f"/eventos/{evento_id}/pauta")["dados"]
            data["votacoes"] = self._get(f"/eventos/{evento_id}/votacoes")["dados"]
            data["orgaos"] = self._get(f"/eventos/{evento_id}/orgaos")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        # Parâmetros validados pelo seu teste XML
        params.setdefault("ordem", "ASC")
        params.setdefault("ordenarPor", "dataHoraInicio")

        # O _paginate lerá os links 'next' que vimos no XML
        for page in self._paginate("/eventos", params=params):
            for evento_resumo in page:
                yield self.fetch_raw(evento_resumo["id"])
