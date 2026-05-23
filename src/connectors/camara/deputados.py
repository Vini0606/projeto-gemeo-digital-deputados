from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class DeputadoConnector(BaseCamaraConnector, IConnector):
    """
    Realiza o Deep Fetch de todos os dados de Deputados.
    """

    def fetch_raw(self, dep_id: int) -> dict[str, Any]:

        print(f"\n🔍 Analisando performance para ID: {dep_id}")

        # 1. Dados Básicos
        with time_it("Dados Biográficos"):
            data = self._get(f"/deputados/{dep_id}")["dados"]

        # 2. Sub-recursos com medição individual
        with time_it("Despesas (Todas as páginas)"):
            params = {"ano": 2022, "ordem": "ASC"}
            data["despesas"] = [
                dict(d, deputado_id=dep_id)
                for p in self._paginate(f"/deputados/{dep_id}/despesas", params=params)
                for d in p
            ]

        with time_it("Discursos (Todas as páginas)"):
            data["discursos"] = [
                dict(d, deputado_id=dep_id)
                for p in self._paginate(f"/deputados/{dep_id}/discursos")
                for d in p
            ]

        with time_it("Frentes Parlamentares"):
            data["frentes"] = [
                dict(f, deputado_id=dep_id)
                for f in self._get(f"/deputados/{dep_id}/frentes")["dados"]
            ]

        with time_it("Órgãos/Comissões"):
            data["orgaos"] = [
                dict(o, deputado_id=dep_id)
                for o in self._get(f"/deputados/{dep_id}/orgaos")["dados"]
            ]

        with time_it("Eventos"):
            data["eventos"] = [
                dict(e, deputado_id=dep_id)
                for p in self._paginate(f"/deputados/{dep_id}/eventos")
                for e in p
            ]

        with time_it("Histórico"):
            data["historico"] = [
                dict(h, deputado_id=dep_id)
                for h in self._get(f"/deputados/{dep_id}/historico")["dados"]
            ]

        with time_it("Mandatos Externos"):
            data["mandatosExternos"] = [
                dict(m, deputado_id=dep_id)
                for m in self._get(f"/deputados/{dep_id}/mandatosExternos")["dados"]
            ]

        with time_it("Ocupações"):
            data["ocupacoes"] = [
                dict(oc, deputado_id=dep_id)
                for oc in self._get(f"/deputados/{dep_id}/ocupacoes")["dados"]
            ]

        with time_it("Profissões"):
            data["profissoes"] = [
                dict(p, deputado_id=dep_id)
                for p in self._get(f"/deputados/{dep_id}/profissoes")["dados"]
            ]

        return data

    def fetch_all(self) -> Generator[dict[str, Any], None, None]:
        params = {"itens": 513}
        for page in self._paginate("/deputados", params=params):
            for dep_resumo in page:
                yield self.fetch_raw(dep_resumo["id"])
