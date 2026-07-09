from __future__ import annotations

import shutil
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def ensure_parent(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)


def read_csv(spark: SparkSession, path: Path, schema: StructType) -> DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"missing source file: {path}")
    return spark.read.option("header", True).schema(schema).csv(str(path))


def read_parquet(spark: SparkSession, path: Path) -> DataFrame:
    if not path.exists():
        raise FileNotFoundError(f"missing lake table: {path}")
    return spark.read.parquet(str(path))


def overwrite_parquet(df: DataFrame, path: Path, partition_by: list[str] | None = None) -> None:
    if path.exists():
        shutil.rmtree(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    writer = df.write.mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.parquet(str(path))


def table_exists(path: Path) -> bool:
    return path.exists() and any(path.glob("*.parquet")) or any(path.glob("**/*.parquet"))
