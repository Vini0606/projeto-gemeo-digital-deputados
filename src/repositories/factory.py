import os

from pyspark.sql import SparkSession

from src.interfaces.repository import IDeltaRepository
from src.repositories.delta_repository import DeltaRepository
from src.repositories.in_memory_repository import InMemoryRepository
from src.repositories.local_parquet_repository import LocalParquetRepository
from src.repositories.s3_repository import S3Repository


class RepositoryFactory:
    @staticmethod
    def create(spark_session: SparkSession | None = None) -> IDeltaRepository:
        env = os.getenv("DEPLOY_ENV", "local").lower()

        match env:
            case "spark":
                if not spark_session:
                    raise ImportError("Ambiente 'spark' exige uma SparkSession ativa.")
                # Base de produção separada em data/delta
                return DeltaRepository(spark_session, storage_path="data/delta")

            case "local":
                # Base de desenvolvimento em data/storage
                return LocalParquetRepository(base_path="data/storage")

            case "test":
                return InMemoryRepository()

            case "aws":
                bucket = os.getenv("S3_BUCKET", "meu-bucket-padrao")
                return S3Repository(bucket=bucket)

            case _:
                raise ValueError(f"Ambiente '{env}' não suportado.")
