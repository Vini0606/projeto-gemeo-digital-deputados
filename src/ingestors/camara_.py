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

# Nota: Você precisará criar esses arquivos a seguir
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

    def sync_all(self, config: dict[str, Any] | None = None):
        """
        Orquestra a ingestão completa seguindo uma configuração opcional.
        Permite definir limites e filtros para cada domínio em um único lugar.
        """
        conf = config or {}

        print("🏗️ Iniciando Sincronização Total do Ecossistema Camara...")

        # 1. Referências (Base para todos os outros)
        self.ingest_referencias()

        # 2. Estruturas Políticas
        self.ingest_legislaturas(**conf.get("legislaturas", {"limit": 5}))
        self.ingest_partidos(**conf.get("partidos", {"limit": 10}))
        self.ingest_blocos(**conf.get("blocos", {"idLegislatura": 57}))

        # 3. Parlamentares e Atuação
        self.ingest_deputados(**conf.get("deputados", {"limit": 1}))
        self.ingest_frentes(**conf.get("frentes", {"idLegislatura": 57, "limit": 10}))
        self.ingest_grupos(**conf.get("grupos", {"limit": 10}))

        # 4. Atividade Legislativa (O "combustível" do RAG)
        self.ingest_orgaos(**conf.get("orgaos", {"limit": 5}))
        self.ingest_proposicoes(**conf.get("proposicoes", {"limit": 2, "ano": 2026}))
        self.ingest_votacoes(**conf.get("votacoes", {"limit": 10}))
        self.ingest_eventos(
            **conf.get("eventos", {"limit": 10, "dataInicio": "2026-03-01"})
        )

    def _save_sub_resource(self, data: list[dict], table_suffix: str, pk: list[str]):
        """Helper genérico para salvar tabelas normalizadas."""
        if not data:
            return

        df = pl.DataFrame(data)
        table_name = f"bronze_camara_{table_suffix}"

        # O merge_into garante a idempotência (não duplica dados se rodar 2x)
        self.repo.merge_into(df, table_name, on=pk)

    def ingest_deputados(self, limit: int | None = None):  # Adicione o limit aqui
        """Orquestra o Deep Sync de Deputados (12+ tabelas)."""
        print("🚀 Iniciando ingestão profunda de Deputados...")

        count = 0
        for dep in self.deputados_conn.fetch_all():
            self._process_deputado(dep)
            print(f"✅ Deputado {dep.get('nomeCivil')} processado.")

            # Lógica de interrupção para testes
            if limit:
                count += 1
                if count >= limit:
                    print(
                        f"⚠️ Limite de {limit} deputados atingido. Interrompendo para teste."
                    )
                    break

    def ingest_proposicoes(self, limit: int | None = None, **filters):
        """Orquestra a ingestão de Projetos de Lei."""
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

    def ingest_legislaturas(self, limit: int | None = None, **filters):
        """Orquestra a ingestão histórica das legislaturas."""
        print(f"🚀 Iniciando ingestão de Legislaturas com filtros: {filters}")
        count = 0
        for leg in self.legislaturas_conn.fetch_all(**filters):
            self._process_legislatura(leg)
            print(f"✅ Legislatura {leg.get('id')} processada.")
            if limit:
                count += 1
                if count >= limit:
                    break

    def ingest_blocos(self, limit: int | None = None, **filters):
        """Orquestra a ingestão dos blocos parlamentares e seus componentes."""
        print(f"🚀 Iniciando ingestão de Blocos com filtros: {filters}")
        count = 0
        for bloco in self.blocos_conn.fetch_all(**filters):
            self._process_bloco(bloco)
            print(f"✅ Bloco {bloco.get('nome')} processado.")
            if limit:
                count += 1
                if count >= limit:
                    break

    def ingest_frentes(self, limit: int | None = None, **filters):
        """Orquestra a ingestão das frentes parlamentares temáticas."""
        print(f"🚀 Iniciando ingestão de Frentes com filtros: {filters}")
        count = 0
        for frente in self.frentes_conn.fetch_all(**filters):
            self._process_frente(frente)
            print(f"✅ Frente {frente.get('titulo')} processada.")
            if limit:
                count += 1
                if count >= limit:
                    break

    def ingest_grupos(self, limit: int | None = None, **filters):
        """Orquestra a ingestão dos grupos parlamentares internacionais."""
        print(f"🚀 Iniciando ingestão de Grupos com filtros: {filters}")
        count = 0
        for grupo in self.grupos_conn.fetch_all(**filters):
            self._process_grupo(grupo)
            print(f"✅ Grupo {grupo.get('nome')} processado.")
            if limit:
                count += 1
                if count >= limit:
                    break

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

    def ingest_referencias(self):
        """Sincroniza os 27 dicionários do Swagger com tratamento de tipos."""
        print("🚀 Iniciando sincronização de dicionários de Referência...")

        for ref in self.referencias_conn.fetch_all():
            suffix = ref["suffix"]
            data = ref["dados"]

            # 1. NORMALIZAÇÃO: Garante que 'data' seja sempre uma lista
            # Alguns endpoints (ex: /referencias/deputados) podem retornar um único dict
            if isinstance(data, dict):
                data = [data]

            # 2. VALIDAÇÃO: Verifica se a lista está vazia
            if not data or len(data) == 0:
                print(f"   ℹ️ Dicionário '{suffix}' está vazio. Pulando...")
                continue

            # 3. LOG DE DEBUG: Identifica qual endpoint está sendo processado
            print(f"   📂 Processando: {suffix} ({len(data)} registros)")

            # 4. EXTRAÇÃO SEGURA DA PK
            sample = data[0]

            # Se sample for uma string ou valor simples, criamos um dict para o Polars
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

            # Gravação no Repositório
            self._save_sub_resource(data, suffix, pk)

    def _process_deputado(self, data: dict[str, Any]):
        """Fatia o objeto 'gordo' do deputado em tabelas Bronze normalizadas."""
        # dep_id = data["id"]

        # 1. Separar dados mestres (tudo que não é lista)
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        df_master = pl.DataFrame([master_fields])
        self.repo.merge_into(df_master, "bronze_camara_deputados_perfil", on=["id"])

        # Mapeamento com chaves primárias corrigidas para evitar ColumnNotFoundError
        sub_resources = {
            # CORREÇÃO: Despesas usam codDocumento como chave única
            "despesas": ("deputados_despesas", ["codDocumento"]),
            # Discursos corrigido (triade de identificação)
            "discursos": (
                "deputados_discursos",
                ["deputado_id", "dataHoraInicio", "uriEvento"],
            ),
            # Recursos que possuem ID numérico padrão
            "eventos": ("deputados_eventos", ["deputado_id", "id"]),
            "frentes": ("deputados_frentes", ["deputado_id", "id"]),
            # Estruturas com chaves compostas para garantir unicidade
            "orgaos": ("deputados_orgaos", ["deputado_id", "idOrgao", "dataInicio"]),
            "historico": (
                "deputados_historico",
                ["deputado_id", "idLegislatura", "siglaPartido"],
            ),
            # Mandatos, Profissões e Ocupações (chaves naturais)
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
        """Fatia a proposição em tabelas Bronze hierárquicas."""
        prop_id = data["id"]

        # 1. Perfil Mestre
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_proposicoes_perfil", on=["id"]
        )

        # 2. Mapeamento Corrigido com Chaves Compostas
        sub_resources = {
            "autores": ("proposicoes_autores", ["idProposicao", "uri"]),
            "temas": ("proposicoes_temas", ["idProposicao", "codTema"]),
            # CORREÇÃO: Tramitações não têm 'id'.
            # A chave única é a Proposição + Data/Hora + Sequência da movimentação.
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

            # Injeção do ID da proposição pai para garantir o relacionamento
            items_with_id = [
                {**item, "idProposicao": prop_id} if isinstance(item, dict) else item
                for item in raw_data
            ]

            self._save_sub_resource(items_with_id, suffix, pk)

    def _process_votacao(self, data: dict[str, Any]):
        """Fatia a sessão de votação e extrai votos individuais."""
        vot_id = data["id"]

        # 1. Perfil da Sessão
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_votacoes_perfil", on=["id"]
        )

        # 2. Processamento de Votos (Flattening já implementado)
        raw_votos = data.get("votos", [])
        if raw_votos:
            print(
                f"   📊 Encontrados {len(raw_votos)} votos individuais para a sessão {vot_id}"
            )
            votos_formatados = []
            for v in raw_votos:
                voto_limpo = {k: val for k, val in v.items() if k != "deputado"}
                voto_limpo["deputado_id"] = v.get("deputado", {}).get("id")
                voto_limpo["idVotacao"] = vot_id
                votos_formatados.append(voto_limpo)

            self._save_sub_resource(
                votos_formatados, "votacoes_votos", ["idVotacao", "deputado_id"]
            )
        else:
            print(f"   ℹ️ Sessão {vot_id} é simbólica (sem votos individuais).")

        # 3. CORREÇÃO: Orientações de Bancada
        raw_orientacoes = data.get("orientacoes", [])
        if raw_orientacoes:
            print(
                f"   📌 Processando {len(raw_orientacoes)} orientações para a sessão {vot_id}"
            )
            orientacoes_com_id = [{**o, "idVotacao": vot_id} for o in raw_orientacoes]

            # AJUSTE DA PK: Trocamos 'siglaPartido' por 'siglaPartidoBloco'
            self._save_sub_resource(
                orientacoes_com_id,
                "votacoes_orientacoes",
                ["idVotacao", "siglaPartidoBloco"],
            )

    def _process_orgao(self, data: dict[str, Any]):
        orgao_id = data["id"]

        # 1. Perfil do Órgão (storage/bronze/camara/orgaos/perfil.parquet)
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_orgaos_perfil", on=["id"]
        )

        # 2. Mapeamento de Sub-recursos com Injeção de ID
        sub_resources = {
            # Membros: idOrgao + id (que é o id do deputado) + dataInicio
            "membros": ("orgaos_membros", ["idOrgao", "id", "dataInicio"]),
            "eventos": ("orgaos_eventos", ["idOrgao", "id"]),
            "votacoes": ("orgaos_votacoes", ["idOrgao", "id"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_data = data.get(key, [])
            if not raw_data:
                continue

            # Injeção do idOrgao para garantir o relacionamento
            items = [{**item, "idOrgao": orgao_id} for item in raw_data]
            self._save_sub_resource(items, suffix, pk)

    def _process_partido(self, data: dict[str, Any]):
        """Fatia o partido em perfil, membros e líderes."""
        partido_id = data["id"]

        # 1. Perfil do Partido
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_partidos_perfil", on=["id"]
        )

        # 2. Mapeamento de Sub-recursos Corrigido
        sub_resources = {
            # Membros: idPartido + id (do deputado)
            "membros": ("partidos_membros", ["idPartido", "id"]),
            # CORREÇÃO: Trocamos 'codTipoLideranca' por 'codTitulo'
            # PK: idPartido + id (deputado) + codTitulo (papel exercido)
            "lideres": ("partidos_lideres", ["idPartido", "id", "codTitulo"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_items = data.get(key, [])
            if not raw_items:
                continue

            # Injeção do idPartido para manter o relacionamento na Bronze
            items = [{**item, "idPartido": partido_id} for item in raw_items]
            self._save_sub_resource(items, suffix, pk)

    def _process_legislatura(self, data: dict[str, Any]):
        """Fatia a legislatura em perfil, lideranças e mesa diretora."""
        leg_id = data["id"]

        # 1. Perfil da Legislatura
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]),
            "bronze_camara_legislaturas_perfil",
            on=["id"],
        )

        # 2. Mapeamento de Sub-recursos com Flattening
        sub_resources = {
            # PK para Líderes: Legislatura + ID Deputado + Título (ex: 'Líder do Bloco')
            "lideres": ("legislaturas_lideres", ["idLegislatura", "id", "titulo"]),
            # PK para Mesa: Legislatura + ID Deputado + Título (ex: '1º Secretário')
            "mesa": ("legislaturas_mesa", ["idLegislatura", "id", "titulo"]),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_items = data.get(key, [])
            if not raw_items:
                continue

            items_formatados = []
            for item in raw_items:
                # Extraímos o ID do objeto aninhado 'parlamentar'
                parlamentar_obj = item.get("parlamentar", {})

                # Criamos um novo dicionário plano
                item_flat = {k: v for k, v in item.items() if k != "parlamentar"}
                item_flat["id"] = parlamentar_obj.get("id")
                item_flat["idLegislatura"] = leg_id

                items_formatados.append(item_flat)

            self._save_sub_resource(items_formatados, suffix, pk)

    def _process_bloco(self, data: dict[str, Any]):
        """Fatia o bloco em perfil e lista de partidos integrantes."""
        bloco_id = data["id"]

        # 1. Perfil do Bloco (storage/bronze/camara/blocos/perfil.parquet)
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_blocos_perfil", on=["id"]
        )

        # 2. Partidos Integrantes (storage/bronze/camara/blocos_partidos.parquet)
        raw_partidos = data.get("partidos", [])
        if raw_partidos:
            # Injetamos o idBloco para garantir o relacionamento na Bronze
            partidos_com_id = [{**p, "idBloco": bloco_id} for p in raw_partidos]

            # PK: idBloco + id (do partido)
            self._save_sub_resource(
                partidos_com_id, "blocos_partidos", ["idBloco", "id"]
            )

    def _process_frente(self, data: dict[str, Any]):
        """Fatia a frente em perfil mestre e lista de membros."""
        frente_id = data["id"]

        # 1. Perfil da Frente (storage/bronze/camara/frentes/perfil.parquet)
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_frentes_perfil", on=["id"]
        )

        # 2. Membros da Frente (storage/bronze/camara/frentes_membros.parquet)
        raw_membros = data.get("membros", [])
        if raw_membros:
            # Injetamos o idFrente para permitir o JOIN na camada Silver/Gold
            membros_com_id = [{**m, "idFrente": frente_id} for m in raw_membros]

            # PK: idFrente + id (do deputado)
            self._save_sub_resource(
                membros_com_id, "frentes_membros", ["idFrente", "id"]
            )

    def _process_grupo(self, data: dict[str, Any]):
        """Fatia o grupo em perfil, membros e histórico."""
        grupo_id = data["id"]

        # 1. Perfil do Grupo
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_grupos_perfil", on=["id"]
        )

        # 2. Mapeamento de Sub-recursos Corrigido
        sub_resources = {
            # Membros: idGrupo + id do parlamentar
            "membros": ("grupos_membros", ["idGrupo", "id"]),
            # CORREÇÃO: Trocamos 'dataHora' por 'dataStatus'
            # PK: idGrupo + idLegislatura + dataStatus
            "historico": (
                "grupos_historico",
                ["idGrupo", "idLegislatura", "dataStatus"],
            ),
        }

        for key, (suffix, pk) in sub_resources.items():
            raw_items = data.get(key, [])
            if not raw_items:
                continue

            # Injeção do idGrupo para manter o relacionamento na camada Bronze
            items = [{**item, "idGrupo": grupo_id} for item in raw_items]
            self._save_sub_resource(items, suffix, pk)

    def _process_evento(self, data: dict[str, Any]):
        evento_id = data["id"]

        # 1. Perfil do Evento (storage/bronze/camara/eventos_perfil.parquet)
        master_fields = {k: v for k, v in data.items() if not isinstance(v, list)}
        self.repo.merge_into(
            pl.DataFrame([master_fields]), "bronze_camara_eventos_perfil", on=["id"]
        )

        # 2. Sub-recursos Hierárquicos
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
                # Normalização: injeta idEvento e garante idDeputado único
                new_item = {**item, "idEvento": evento_id}
                if key == "deputados":
                    new_item["idDeputado"] = item.get("id")

                items_formatados.append(new_item)

            # Gravação via Repositório com Schema Alignment (resiliente a structs)
            self._save_sub_resource(items_formatados, path_suffix, pk)
