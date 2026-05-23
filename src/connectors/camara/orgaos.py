from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class OrgaoConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar Comissões, Conselhos e seus Membros.
    """

    def fetch_raw(self, orgao_id: int) -> dict[str, Any]:
        # 1. Dados Básicos do Órgão
        with time_it(f"Perfil Órgão {orgao_id}"):
            data = self._get(f"/orgaos/{orgao_id}")["dados"]

        # 2. Deep Fetch de Sub-recursos
        with time_it(f"Sub-recursos Órgão {orgao_id}"):
            # Membros, Eventos e Votações Internas usando _get para evitar erros de parâmetro
            data["membros"] = self._get(f"/orgaos/{orgao_id}/membros")["dados"]
            data["eventos"] = self._get(f"/orgaos/{orgao_id}/eventos")["dados"]
            data["votacoes"] = self._get(f"/orgaos/{orgao_id}/votacoes")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        """
        Lista órgãos ativos. Usamos _get em vez de _paginate para evitar
        conflitos de parâmetros de paginação com filtros de tipo.
        """
        # Removemos o setdefault("itens", 100) para não corromper a URL
        response = self._get("/orgaos", params=params)

        for orgao_resumo in response["dados"]:
            yield self.fetch_raw(orgao_resumo["id"])
