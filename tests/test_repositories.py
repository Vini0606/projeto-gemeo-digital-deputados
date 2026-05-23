from pathlib import Path

import polars as pl
import pytest

from src.repositories.in_memory_repository import InMemoryRepository
from src.repositories.local_parquet_repository import LocalParquetRepository


@pytest.fixture
def sample_df():
    """Gera um DataFrame sintético para os testes."""
    return pl.DataFrame(
        {"id": [1, 2], "nome": ["Deputado A", "Deputado B"], "partido": ["P1", "P2"]}
    )


@pytest.fixture
def repo_instances(tmp_path):
    """
    Retorna instâncias dos repositórios para parametrização.
    tmp_path é uma fixture do pytest que cria um diretório temporário para o teste.
    """
    return [InMemoryRepository(), LocalParquetRepository(base_path=str(tmp_path))]


@pytest.mark.parametrize(
    "repo", [InMemoryRepository(), LocalParquetRepository(base_path="tests/temp_data")]
)
class TestRepositoryLSP:
    """
    Suíte de testes que garante que qualquer implementação de IDeltaRepository
    respeita o contrato base (LSP).
    """

    def test_write_read_roundtrip(self, repo, sample_df):
        # Arrange
        table_name = "test_table"

        # Act
        repo.write(sample_df, table_name, mode="overwrite")
        result = repo.read(table_name)

        # Assert
        assert result.shape == (2, 3)
        assert result.frame_equal(sample_df)

    def test_merge_into_upsert_logic(self, repo, sample_df):
        # Arrange
        table_name = "merge_table"
        repo.write(sample_df, table_name, mode="overwrite")

        # Novo dado com um ID repetido (Update) e um ID novo (Insert)
        incremental_df = pl.DataFrame(
            {
                "id": [1, 3],
                "nome": ["Deputado A Alterado", "Deputado C"],
                "partido": ["P1", "P3"],
            }
        )

        # Act
        repo.merge_into(incremental_df, table_name, on=["id"])
        result = repo.read(table_name).sort("id")

        # Assert
        # Deve ter 3 linhas (ID 1 atualizado, ID 2 mantido, ID 3 inserido)
        assert result.height == 3
        assert result.filter(pl.col("id") == 1)["nome"][0] == "Deputado A Alterado"
        assert result.filter(pl.col("id") == 3)["nome"][0] == "Deputado C"

    def test_time_travel_behavior(self, repo, sample_df):
        """
        Garante que o repositório suporte Time Travel ou avise que não suporta.
        """
        table_name = "versioned_table"
        repo.write(sample_df, table_name, mode="overwrite")

        if isinstance(repo, InMemoryRepository):
            # Act
            repo.write(
                sample_df.with_columns(pl.lit("Novo").alias("nome")),
                table_name,
                mode="overwrite",
            )
            v0 = repo.time_travel(table_name, 0)

            # Assert
            assert v0.filter(pl.col("id") == 1)["nome"][0] == "Deputado A"

        elif isinstance(repo, LocalParquetRepository):
            # Deve levantar NotImplementedError conforme o contrato
            with pytest.raises(NotImplementedError):
                repo.time_travel(table_name, 0)

    def test_sql_query_interface(self, repo, sample_df):
        # Arrange
        table_name = "query_table"
        repo.write(sample_df, table_name, mode="overwrite")

        # Act
        # Nota: O LocalParquetRepository usa DuckDB, o InMemory usa Polars SQL.
        # Ambos devem aceitar a sintaxe padrão.
        sql = f"SELECT nome FROM {table_name} WHERE id = 2"
        result = repo.query(sql)

        # Assert
        assert result["nome"][0] == "Deputado B"


# Limpeza opcional após os testes
@pytest.fixture(scope="session", autouse=True)
def cleanup():
    yield
    import shutil

    if Path("tests/temp_data").exists():
        shutil.rmtree("tests/temp_data")
