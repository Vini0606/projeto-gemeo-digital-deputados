from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class VotacaoConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar o placar e os votos individuais das sessões.
    """

    def fetch_raw(self, votacao_id: str) -> dict[str, Any]:
        with time_it(f"Sessão de Votação {votacao_id}"):
            data = self._get(f"/votacoes/{votacao_id}")["dados"]

        with time_it(f"Votos e Orientações {votacao_id}"):
            # CORREÇÃO: Usamos _get em vez de _paginate para evitar o erro 400 (itens=100)
            # A API da Câmara costuma retornar todos os votos de uma vez neste endpoint
            data["votos"] = [
                dict(v, idVotacao=votacao_id)
                for v in self._get(f"/votacoes/{votacao_id}/votos")["dados"]
            ]

            # Orientações de bancada/partido
            data["orientacoes"] = self._get(f"/votacoes/{votacao_id}/orientacoes")[
                "dados"
            ]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        # O _paginate continua sendo usado apenas para a LISTA de votações
        params.setdefault("itens", 100)
        params.setdefault("ordem", "DESC")

        for page in self._paginate("/votacoes", params=params):
            for vot_resumo in page:
                yield self.fetch_raw(vot_resumo["id"])
