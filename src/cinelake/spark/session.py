from __future__ import annotations

from pyspark.sql import SparkSession

from cinelake.config import AppConfig


def create_spark(config: AppConfig, job_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(f"{config.app_name}.{job_name}")
        .master(config.spark.master)
        .config("spark.sql.warehouse.dir", str(config.warehouse_dir))
        .config("spark.sql.shuffle.partitions", str(config.spark.shuffle_partitions))
        .config("spark.driver.memory", config.spark.driver_memory)
        .config("spark.local.dir", config.spark.local_dir)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .getOrCreate()
    )
