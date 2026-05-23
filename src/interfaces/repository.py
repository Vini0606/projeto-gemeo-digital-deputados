from typing import Literal, Protocol, runtime_checkable

import polars as pl


@runtime_checkable
class IReadRepository(Protocol):
    """
    Interface Segregation: Contrato de Leitura.
    Define os métodos necessários para extração de dados sem permissão de alteração.
    """

    def read(self, table: str) -> pl.DataFrame:
        """
        Carrega o estado atual de uma tabela persistida para a memória.

        Args:
            table (str): Nome ou identificador da tabela (ex: 'bronze_deputados').

        Returns:
            pl.DataFrame: Representação tabular dos dados carregados.

        Raises:
            FileNotFoundError: Caso a tabela não exista no repositório.
        """
        ...

    def query(self, sql: str) -> pl.DataFrame:
        """
        Executa uma consulta SQL ad-hoc sobre o contexto do repositório.

        Ideal para abstrair a engine de processamento (DuckDB, Polars SQL ou Spark),
        permitindo que o chamador filtre ou agregue dados sem carregar tudo em RAM.

        Args:
            sql (str): String contendo a query SQL válida para a engine do repositório.

        Returns:
            pl.DataFrame: Resultado processado da consulta.
        """
        ...


@runtime_checkable
class IWriteRepository(Protocol):
    """
    Interface Segregation: Contrato de Escrita.
    Define métodos para persistência e sincronização de dados.
    """

    def write(
        self,
        df: pl.DataFrame,
        table: str,
        mode: Literal["append", "overwrite"] = "append",
    ) -> None:
        """
        Persiste atomicamente um DataFrame em uma estrutura física ou lógica.

        Args:
            df (pl.DataFrame): Conjunto de dados a ser persistido.
            table (str): Identificador da tabela de destino.
            mode (str):
                'append': Adiciona os dados ao final da tabela existente.
                'overwrite': Substitui todo o conteúdo da tabela pelos novos dados.
        """
        ...

    def merge_into(self, df: pl.DataFrame, table: str, on: list[str]) -> None:
        """
        Realiza uma operação de 'Upsert' (Update + Insert) baseada em chaves.

        Sincroniza a tabela de destino com os dados fornecidos, atualizando registros
        onde a chave coincide e inserindo novos onde não há correspondência.

        Args:
            df (pl.DataFrame): Dados incrementais para a sincronização.
            table (str): Tabela alvo que sofrerá a mutação.
            on (list[str]): Colunas que definem a unicidade do registro.
        """
        ...


@runtime_checkable
class IDeltaRepository(IReadRepository, IWriteRepository, Protocol):
    """
    Contrato Especializado para Gerenciamento de Tabelas Delta.
    Implementa suporte a Time Travel, Otimização e Auditoria de Log.
    """

    def time_travel(self, table: str, version: int) -> pl.DataFrame:
        """
        Acessa uma versão histórica imutável dos dados.

        Utiliza o Transaction Log para reconstruir o estado da tabela em
        determinado ponto do passado, garantindo reprodutibilidade em modelos de IA.

        Args:
            table (str): Nome da tabela.
            version (int): Número da versão desejada no histórico do Delta.

        Returns:
            pl.DataFrame: O estado dos dados conforme existiam naquela versão.
        """
        ...

    def history(self, table: str) -> pl.DataFrame:
        """
        Recupera o log de auditoria operacional da tabela.

        Args:
            table (str): Nome da tabela.

        Returns:
            pl.DataFrame: Tabela contendo timestamp, usuário, operação e métricas
                         de cada alteração realizada (commit).
        """
        ...

    def optimize(self, table: str, z_order_by: list[str] | None = None) -> None:
        """
        Executa manutenção física para melhoria de performance de leitura.

        Realiza o 'Compaction' (junta arquivos pequenos) e, opcionalmente,
        o 'Z-Ordering' para otimizar o skipping de dados em consultas por
        determinadas colunas.

        Args:
            table (str): Tabela a ser otimizada.
            z_order_by (list[str], optional): Colunas para indexação multidimensional.
        """
        ...

    def vacuum(self, table: str, retention_hours: int = 168) -> None:
        """
        Remove fisicamente arquivos de dados obsoletos.

        Elimina arquivos que não são mais referenciados por nenhuma versão do log
        ativa, liberando espaço em disco/cloud storage.

        Args:
            table (str): Tabela alvo da limpeza.
            retention_hours (int): Tempo mínimo de retenção (padrão 7 dias/168h)
                                  para evitar deleção de arquivos em uso por
                                  transações paralelas.
        """
        ...
