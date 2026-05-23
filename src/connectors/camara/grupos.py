from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class GrupoConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar Grupos de Cooperação Interparlamentar.
    """

    def fetch_raw(self, grupo_id: int) -> dict[str, Any]:
        # 1. Perfil Básico do Grupo
        with time_it(f"Perfil Grupo {grupo_id}"):
            data = self._get(f"/grupos/{grupo_id}")["dados"]

        # 2. Deep Fetch de Sub-recursos (Membros e Histórico)
        with time_it(f"Sub-recursos Grupo {grupo_id}"):
            # Lista de parlamentares integrantes do grupo
            data["membros"] = self._get(f"/grupos/{grupo_id}/membros")["dados"]

            # Variações de estado do grupo ao longo do tempo
            data["historico"] = self._get(f"/grupos/{grupo_id}/historico")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        """
        Lista todos os grupos. Usamos _get para evitar erros de
        parâmetros de paginação não suportados.
        """
        # O endpoint /grupos é pequeno, o _get resolve sem quebrar
        response = self._get("/grupos", params=params)

        for grupo_resumo in response["dados"]:
            yield self.fetch_raw(grupo_resumo["id"])
