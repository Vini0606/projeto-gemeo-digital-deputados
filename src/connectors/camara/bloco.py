from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class BlocoConnector(BaseCamaraConnector, IConnector):
    """
    Especialista em capturar coalizões e sua composição partidária.
    """

    def fetch_raw(self, bloco_id: int) -> dict[str, Any]:
        # 1. Dados Mestres do Bloco
        with time_it(f"Perfil Bloco {bloco_id}"):
            data = self._get(f"/blocos/{bloco_id}")["dados"]

        # 2. Deep Fetch da Composição (Partidos integrantes)
        with time_it(f"Composição Partidária Bloco {bloco_id}"):
            # Captura a lista de partidos que formam o bloco
            data["partidos"] = self._get(f"/blocos/{bloco_id}/partidos")["dados"]

        return data

    def fetch_all(self, **params) -> Generator[dict[str, Any], None, None]:
        params.setdefault("itens", 100)

        for page in self._paginate("/blocos", params=params):
            for bloco_resumo in page:
                yield self.fetch_raw(bloco_resumo["id"])
