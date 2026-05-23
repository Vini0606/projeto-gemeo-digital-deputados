from typing import Any

import polars as pl

from src.connectors.camara.bloco import BlocoConnector
from src.connectors.camara.deputados import DeputadoConnector
from src.connectors.camara.eventos import EventoConnector
from src.connectors.camara.frentes import FrenteConnector
from src.connectors.camara.grupos import GrupoConnector
from src.connectors.camara.legislaturas import LegislaturaConnector
from src.connectors.camara.orgaos import OrgaoConnector
from src.connectors.camara.partidos import PartidoConnector
from src.connectors.camara.proposicoes import ProposicaoConnector
from src.connectors.camara.referencias import ReferenciaConnector
from src.connectors.camara.votacoes import VotacaoConnector
from src.repositories.factory import RepositoryFactory


class CamaraIngestor:
    def __init__(self):
        
        self.repo = RepositoryFactory.create()

        # Conectores Especializados
        self.deputados_conn = DeputadoConnector()
        self.proposicoes_conn = ProposicaoConnector()
        self.votacoes_conn = VotacaoConnector()
        self.orgaos_conn = OrgaoConnector()
        self.partidos_conn = PartidoConnector()
        self.legislaturas_conn = LegislaturaConnector()
        self.blocos_conn = BlocoConnector()
        self.frentes_conn = FrenteConnector()
        self.grupos_conn = GrupoConnector()
        self.eventos_conn = EventoConnector()
        self.referencias_conn = ReferenciaConnector()

        # --- ESTRUTURA DE BUFFERING EM MEMÓRIA ---
        self._buffers: dict[str, list[dict]] = {}
        self._pk_map: dict[str, list[str]] = {}

    def _buffer_data(self, table_name: str, data: list[dict], pk: list[str]):
        """Acumula os registros em memória associando-os à sua respectiva PK."""
        if not data:
            return
        if table_name not in self._buffers:
            self._buffers[table_name] = []
            self._pk_map[table_name] = pk
        self._buffers[table_name].extend(data)

    def _save_sub_resource(self, data: list[dict], table_suffix: str, pk: list[str]):
        """Roteia o salvamento de sub-recursos para o acumulador de memória."""
        table_name = f"bronze_camara_{table_suffix}"
        self._buffer_data(table_name, data, pk)

    def _save_master_resource(self, data: dict, table_name: str, pk: list[str]):
        """Roteia os dados biográficos/perfis mestres para o buffer."""
        self._buffer_data(table_name, [data], pk)

    def flush_buffers(self):
        """Despeja em lote todos os dataframes acumulados no repositório Parquet."""
        if not self._buffers:
            return

        print("\n💾 [BULK COMMIT] Gravando dados acumulados no disco...")
        for table_name, rows in self._buffers.items():
            if not rows:
                continue
            pk = self._pk_map[table_name]
            print(f"   📥 Enviando {len(rows)} registros para '{table_name}'...")

            df = pl.DataFrame(rows)
            # Aciona o motor do repositório com alinhamento de esquemas e proteção contra duplicatas
            self.repo.merge_into(df, table_name, on=pk)

        # Limpa o estado da memória para a próxima ingestão do ecossistema
        self._buffers.clear()
        self._pk_map.clear()
        print("✅ Lote consolidado com sucesso no Data Lake!\n")

    def sync_all(self, config: dict[str, Any] | None = None):
        """
        Orquestra a ingestão completa de forma automatizada.
        Centraliza filtros e limites de execução do pipeline.
        """
        conf = config or {}

        print("🏗️ Iniciando Sincronização Total do Ecossistema Camara...")

        # 1. Referências (Base de tradução dimensional)
        self.ingest_referencias()

        # 2. Estruturas Políticas
        self.ingest_legislaturas(**conf.get("legislaturas", {"limit": 5}))
        self.ingest_partidos(**conf.get("partidos", {"limit": 10}))
        self.ingest_blocos(**conf.get("blocos", {"idLegislatura": 57}))

        # 3. Parlamentares e Atuação
        self.ingest_deputados(**conf.get("deputados", {"limit": 1}))
        self.ingest_frentes(**conf.get("frentes", {"idLegislatura": 57, "limit": 10}))
        self.ingest_grupos(**conf.get("grupos", {"limit": 10}))

        # 4. Atividade Legislativa (Combustível do RAG)
        self.ingest_orgaos(**conf.get("orgaos", {"limit": 5}))
        self.ingest_proposicoes(**conf.get("proposicoes", {"limit": 2, "ano": 2026}))
        self.ingest_votacoes(**conf.get("votacoes", {"limit": 10}))
        self.ingest_eventos(
            **conf.get("eventos", {"limit": 10, "dataInicio": "2026-03-01"})
        )

    def ingest_deputados(self, limit: int | None = None):
        print("🚀 Iniciando ingestão profunda de Deputados...")
        count = 0
        for dep in self.deputados_conn.fetch_all():
            self._process_deputado(dep)
            print(f"✅ Deputado {dep.get('nomeCivil')} processado.")

            if limit:
                count += 1
                if count >= limit:
                    print(f"⚠️ Limite de {limit} deputados atingido. Interrompendo.")
                    break
        self.flush_buffers()

    def ingest_proposicoes(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Proposições com filtros: {filters}")
        count = 0
        for prop in self.proposicoes_conn.fetch_all(**filters):
            self._process_proposicao(prop)
            print(
                f"✅ Proposição {prop.get('siglaTipo')} {prop.get('numero')}/{prop.get('ano')} processada."
            )

            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_votacoes(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Votações com filtros: {filters}")
        count = 0
        for vot in self.votacoes_conn.fetch_all(**filters):
            self._process_votacao(vot)
            print(f"✅ Sessão de Votação {vot.get('id')} processada.")
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_orgaos(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Órgãos com filtros: {filters}")
        count = 0
        for orgao in self.orgaos_conn.fetch_all(**filters):
            self._process_orgao(orgao)
            print(f"✅ Órgão {orgao.get('sigla')} processado.")
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_partidos(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Partidos com filtros: {filters}")
        count = 0
        for partido in self.partidos_conn.fetch_all(**filters):
            self._process_partido(partido)
            print(f"✅ Partido {partido.get('sigla')} processado.")
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_legislaturas(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Legislaturas com filtros: {filters}")
        count = 0
        for leg in self.legislaturas_conn.fetch_all(**filters):
            self._process_legislatura(leg)
            print(f"✅ Legislatura {leg.get('id')} processada.")
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_blocos(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Blocos com filtros: {filters}")
        count = 0
        for bloco in self.blocos_conn.fetch_all(**filters):
            self._process_bloco(bloco)
            print(f"✅ Bloco {bloco.get('nome')} processado.")
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_frentes(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Frentes com filtros: {filters}")
        count = 0
        for frente in self.frentes_conn.fetch_all(**filters):
            self._process_frente(frente)
            print(f"✅ Frente {frente.get('titulo')} processada.")
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_grupos(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Grupos com filtros: {filters}")
        count = 0
        for grupo in self.grupos_conn.fetch_all(**filters):
            self._process_grupo(grupo)
            print(f"✅ Grupo {grupo.get('nome')} processado.")
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_eventos(self, limit: int | None = None, **filters):
        print(f"🚀 Iniciando ingestão de Eventos com filtros: {filters}")
        count = 0
        for evento in self.eventos_conn.fetch_all(**filters):
            self._process_evento(evento)
            print(
                f"✅ Evento {evento.get('id')} ({evento.get('descricaoTipo')}) processado."
            )
            if limit:
                count += 1
                if count >= limit:
                    break
        self.flush_buffers()

    def ingest_referencias(self):
        print("🚀 Iniciando sincronização de dicionários de Referência...")
        for ref in self.referencias_conn.fetch_all():
            suffix = ref["suffix"]
            data = ref["dados"]

            if isinstance(data, dict):
                data = [data]

            if not data or len(data) == 0:
                print(f"   ℹ️ Dicionário '{suffix}' está vazio. Pulando...")
                continue

            print(f"   📂 Processando: {suffix} ({len(data)} registros)")
            sample = data[0]

            if not isinstance(sample, dict):
                data = [{"valor": v} for v in data]
                pk = ["valor"]
            else:
                if "id" in sample:
                    pk = ["id"]
                elif "cod" in sample:
                    pk = ["cod"]
                elif "sigla" in sample:
                    pk = ["sigla"]
                else:
                    pk = list(sample.keys())

            self._save_sub_resource(data, suffix, pk)
        self.flush_buffers()

    def _process_deputado(self, data: dict[str, Any]):
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(
            master_fields, "bronze_camara_deputados_perfil", ["id"]
        )

        sub_resources = {
            "despesas": ("deputados_despesas", ["codDocumento"]),
            "discursos": (
                "deputados_discursos",
                ["deputado_id", "dataHoraInicio", "uriEvento"],
            ),
            "eventos": ("deputados_eventos", ["deputado_id", "id"]),
            "frentes": ("deputados_frentes", ["deputado_id", "id"]),
            "orgaos": ("deputados_orgaos", ["deputado_id", "idOrgao", "dataInicio"]),
            "historico": (
                "deputados_historico",
                ["deputado_id", "idLegislatura", "siglaPartido"],
            ),
            "mandatosExternos": (
                "deputados_mandatosExternos",
                ["deputado_id", "cargo", "siglaUf", "anoInicio"],
            ),
            "profissoes": ("deputados_profissoes", ["deputado_id", "titulo"]),
            "ocupacoes": ("deputados_ocupacoes", ["deputado_id", "titulo", "entidade"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            self._save_sub_resource(data.get(key, []), suffix, pk)

    def _process_proposicao(self, data: dict[str, Any]):
        prop_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(
            master_fields, "bronze_camara_proposicoes_perfil", ["id"]
        )

        sub_resources = {
            "autores": ("proposicoes_autores", ["idProposicao", "uri"]),
            "temas": ("proposicoes_temas", ["idProposicao", "codTema"]),
            "tramitacoes": (
                "proposicoes_tramitacoes",
                ["idProposicao", "dataHora", "sequencia"],
            ),
            "relacionadas": ("proposicoes_relacionadas", ["idProposicao", "id"]),
            "votacoes": ("proposicoes_votacoes", ["idProposicao", "id"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_data = data.get(key, [])
            if not raw_data:
                continue

            items_with_id = [
                {**item, "idProposicao": prop_id} if isinstance(item, dict) else item
                for item in raw_data
            ]
            self._save_sub_resource(items_with_id, suffix, pk)

    def _process_votacao(self, data: dict[str, Any]):
        vot_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(
            master_fields, "bronze_camara_votacoes_perfil", ["id"]
        )

        raw_votos = data.get("votos", [])
        if raw_votos:
            votos_formatados = []
            for v in raw_votos:
                voto_limpo = {k: val for k, val in v.items() if k != "deputado"}
                voto_limpo["deputado_id"] = v.get("deputado", {}).get("id")
                voto_limpo["idVotacao"] = vot_id
                votos_formatados.append(voto_limpo)
            self._save_sub_resource(
                votos_formatados, "votacoes_votos", ["idVotacao", "deputado_id"]
            )

        raw_orientacoes = data.get("orientacoes", [])
        if raw_orientacoes:
            orientacoes_com_id = [{**o, "idVotacao": vot_id} for o in raw_orientacoes]
            self._save_sub_resource(
                orientacoes_com_id,
                "votacoes_orientacoes",
                ["idVotacao", "siglaPartidoBloco"],
            )

    def _process_orgao(self, data: dict[str, Any]):
        orgao_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(master_fields, "bronze_camara_orgaos_perfil", ["id"])

        sub_resources = {
            "membros": ("orgaos_membros", ["idOrgao", "id", "dataInicio"]),
            "eventos": ("orgaos_eventos", ["idOrgao", "id"]),
            "votacoes": ("orgaos_votacoes", ["idOrgao", "id"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_data = data.get(key, [])
            if not raw_data:
                continue
            items = [{**item, "idOrgao": orgao_id} for item in raw_data]
            self._save_sub_resource(items, suffix, pk)

    def _process_partido(self, data: dict[str, Any]):
        partido_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(
            master_fields, "bronze_camara_partidos_perfil", ["id"]
        )

        sub_resources = {
            "membros": ("partidos_membros", ["idPartido", "id"]),
            "lideres": ("partidos_lideres", ["idPartido", "id", "codTitulo"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_items = data.get(key, [])
            if not raw_items:
                continue
            items = [{**item, "idPartido": partido_id} for item in raw_items]
            self._save_sub_resource(items, suffix, pk)

    def _process_legislatura(self, data: dict[str, Any]):
        leg_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(
            master_fields, "bronze_camara_legislaturas_perfil", ["id"]
        )

        sub_resources = {
            "lideres": ("legislaturas_lideres", ["idLegislatura", "id", "titulo"]),
            "mesa": ("legislaturas_mesa", ["idLegislatura", "id", "titulo"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_items = data.get(key, [])
            if not raw_items:
                continue

            items_formatados = []
            for item in raw_items:
                parlamentar_obj = item.get("parlamentar", {})
                item_flat = {k: v for k, v in item.items() if k != "parlamentar"}
                item_flat["id"] = parlamentar_obj.get("id")
                item_flat["idLegislatura"] = leg_id
                items_formatados.append(item_flat)
            self._save_sub_resource(items_formatados, suffix, pk)

    def _process_bloco(self, data: dict[str, Any]):
        bloco_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(master_fields, "bronze_camara_blocos_perfil", ["id"])

        raw_partidos = data.get("partidos", [])
        if raw_partidos:
            partidos_com_id = [{**p, "idBloco": bloco_id} for p in raw_partidos]
            self._save_sub_resource(
                partidos_com_id, "blocos_partidos", ["idBloco", "id"]
            )

    def _process_frente(self, data: dict[str, Any]):
        frente_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(
            master_fields, "bronze_camara_frentes_perfil", ["id"]
        )

        raw_membros = data.get("membros", [])
        if raw_membros:
            membros_com_id = [{**m, "idFrente": frente_id} for m in raw_membros]
            self._save_sub_resource(
                membros_com_id, "frentes_membros", ["idFrente", "id"]
            )

    def _process_grupo(self, data: dict[str, Any]):
        grupo_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(master_fields, "bronze_camara_grupos_perfil", ["id"])

        sub_resources = {
            "membros": ("grupos_membros", ["idGrupo", "id"]),
            "historico": (
                "grupos_historico",
                ["idGrupo", "idLegislatura", "dataStatus"],
            ),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_items = data.get(key, [])
            if not raw_items:
                continue
            items = [{**item, "idGrupo": grupo_id} for item in raw_items]
            self._save_sub_resource(items, suffix, pk)

    def _process_evento(self, data: dict[str, Any]):
        evento_id = data["id"]
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self._save_master_resource(
            master_fields, "bronze_camara_eventos_perfil", ["id"]
        )

        sub_resources = {
            "deputados": ("eventos_presencas", ["idEvento", "idDeputado"]),
            "pauta": ("eventos_pauta", ["idEvento", "ordem"]),
            "votacoes": ("eventos_votacoes", ["idEvento", "id"]),
            "orgaos": ("eventos_orgaos", ["idEvento", "id"]),
        }

        for key, (path_suffix, pk) in sub_resources.items():
            raw_items = data.get(key, [])
            if not raw_items:
                continue

            items_formatados = []
            for item in raw_items:
                new_item = {**item, "idEvento": evento_id}
                if key == "deputados":
                    new_item["idDeputado"] = item.get("id")
                items_formatados.append(new_item)
            self._save_sub_resource(items_formatados, path_suffix, pk)
