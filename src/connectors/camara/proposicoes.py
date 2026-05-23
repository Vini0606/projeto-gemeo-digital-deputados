from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class ProposicaoConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar Projetos de Lei e outras matérias legislativas.
    """

    def fetch_raw(self, prop_id: int) -> dict[str, Any]:
        # 1. Dados Básicos
        with time_it(f"Perfil Proposição {prop_id}"):
            data = self._get(f"/proposicoes/{prop_id}")["dados"]

        # 2. Deep Fetch de Sub-recursos (Usando _get para evitar o erro 400)
        with time_it(f"Sub-recursos Proposição {prop_id}"):
            data["autores"] = self._get(f"/proposicoes/{prop_id}/autores")["dados"]
            data["temas"] = self._get(f"/proposicoes/{prop_id}/temas")["dados"]

            # Mudança: Usamos _get em vez de _paginate para evitar parâmetros extras
            # A API retorna a lista completa de tramitações direto em 'dados'
            data["tramitacoes"] = [
                dict(t, idProposicao=prop_id)
                for t in self._get(f"/proposicoes/{prop_id}/tramitacoes")["dados"]
            ]

            # Relacionadas e Votações também costumam ser listas curtas
            data["relacionadas"] = self._get(f"/proposicoes/{prop_id}/relacionadas")[
                "dados"
            ]
            data["votacoes"] = self._get(f"/proposicoes/{prop_id}/votacoes")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        # O _paginate continua sendo ótimo para a lista MESTRA de proposições
        params.setdefault("itens", 100)
        params.setdefault("ordem", "ASC")
        params.setdefault("ordenarPor", "id")

        for page in self._paginate("/proposicoes", params=params):
            for prop_resumo in page:
                yield self.fetch_raw(prop_resumo["id"])
