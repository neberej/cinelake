from __future__ import annotations

from cinelake.config import AppConfig
from cinelake.datasets.movielens import RAW_TABLES
from cinelake.io.lake import overwrite_parquet, read_csv
from cinelake.paths import bronze
from cinelake.quality.checks import assert_checks, require_non_empty
from cinelake.spark.session import create_spark


def run(config: AppConfig) -> None:
    spark = create_spark(config, "ingest_movielens")

    try:
        for table_name, (filename, schema) in RAW_TABLES.items():
            source = config.raw_dir / filename
            target = bronze(config, table_name)

            df = read_csv(spark, source, schema)
            assert_checks([require_non_empty(df, f"bronze.{table_name}.non_empty")])

            overwrite_parquet(df, target)
            print(f"wrote bronze.{table_name}: {target}")
    finally:
        spark.stop()
