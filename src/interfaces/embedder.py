from typing import Any, Protocol, runtime_checkable

import polars as pl


@runtime_checkable
class IEmbedder(Protocol):
    """
    Contrato para modelos de representação vetorial (Embeddings).

    Transforma texto em coordenadas numéricas em um espaço latente de alta
    dimensionalidade, permitindo cálculos de similaridade semântica.
    """

    def embed(self, texts: list[str]) -> list[list[float]]:
        """
        Gera embeddings para uma lista de documentos ou frases.

        Args:
            texts (list[str]): Lista de strings a serem vetorizadas.

        Returns:
            list[list[float]]: Matriz de vetores representando o significado dos textos.
        """
        ...


@runtime_checkable
class IVectorStore(Protocol):
    """
    Contrato para Bancos de Dados Vetoriais.

    Abstrai a persistência e a busca por vizinhos mais próximos (ANN),
    facilitando a troca entre implementações como ChromaDB, Qdrant ou OpenSearch.
    """

    def add(
        self, texts: list[str], metadatas: list[dict[str, Any]], ids: list[str]
    ) -> None:
        """
        Indexa novos documentos no banco vetorial.

        Args:
            texts (list[str]): O conteúdo textual a ser indexado.
            metadatas (list[dict[str, Any]]): Metadados associados (ex: id_deputado, partido).
            ids (list[str]): Identificadores únicos para cada documento/chunk.
        """
        ...

    def search(
        self, query: str, k: int = 5, filter: dict[str, Any] | None = None
    ) -> pl.DataFrame:
        """
        Realiza uma busca semântica por similaridade.

        Args:
            query (str): A pergunta ou termo de busca em linguagem natural.
            k (int): Quantidade de resultados mais similares a retornar.
            filter (dict, optional): Filtros de metadados (ex: {"partido": "PT"}).

        Returns:
            pl.DataFrame: Resultados ordenados por score, contendo textos e metadados.
        """
        ...

    def delete(self, ids: list[str]) -> None:
        """
        Remove documentos específicos do índice vetorial.

        Args:
            ids (list[str]): Lista de identificadores únicos a serem removidos.
        """
        ...
