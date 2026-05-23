from collections.abc import Generator
from typing import Any

from src.interfaces.connector import IConnector
from src.utils.performance import time_it

from .base import BaseCamaraConnector


class ReferenciaConnector(BaseCamaraConnector, IConnector):
    """
    Captura os 27 dicionários de referência oficiais da Câmara.
    """

    # Lista extraída rigorosamente do Swagger da API v2
    ENDPOINTS = [
        "deputados",
        "deputados/codSituacao",
        "deputados/codTipoProfissao",
        "deputados/siglaUF",
        "deputados/tipoDespesa",
        "eventos",
        "eventos/codSituacaoEvento",
        "eventos/codTipoEvento",
        "orgaos",
        "orgaos/codSituacao",
        "orgaos/codTipoOrgao",
        "proposicoes",
        "proposicoes/codSituacao",
        "proposicoes/codTema",
        "proposicoes/codTipoAutor",
        "proposicoes/codTipoTramitacao",
        "proposicoes/siglaTipo",
        "situacoesDeputado",
        "situacoesEvento",
        "situacoesOrgao",
        "situacoesProposicao",
        "tiposAutor",
        "tiposEvento",
        "tiposOrgao",
        "tiposProposicao",
        "tiposTramitacao",
        "uf",
    ]

    def fetch_all(self) -> Generator[dict[str, Any], None, None]:
        for endpoint in self.ENDPOINTS:
            with time_it(f"Referência: {endpoint}"):
                # Substituímos a barra por underscore para manter a estrutura plana (flat)
                table_suffix = f"referencias_{endpoint.replace('/', '_')}"

                try:
                    # Chamada direta ao endpoint de referência
                    response = self._get(f"/referencias/{endpoint}")
                    data = response.get("dados", [])

                    if data:
                        yield {"suffix": table_suffix, "dados": data}
                except Exception as e:
                    print(f"⚠️ Erro ao capturar '{endpoint}': {e}")

    def fetch_raw(self, identifier: Any) -> dict[str, Any]:
        return {}
