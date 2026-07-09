from __future__ import annotations

import os
from pathlib import Path

import yaml
from pydantic import BaseModel, Field


class SparkConfig(BaseModel):
    master: str = "local[*]"
    shuffle_partitions: int = 96
    driver_memory: str = "6g"
    local_dir: str = "/workspace/tmp/spark"


class MovieLensConfig(BaseModel):
    dataset: str = "ml-25m"
    min_ratings_for_public_movie: int = 75
    top_movie_limit: int = 5000
    max_tags_per_movie: int = 40
    similar_movies_per_movie: int = 24
    als_active_user_limit: int = 10000
    als_min_user_ratings: int = 20
    als_recommendations_per_user: int = 20


class ServingConfig(BaseModel):
    db_name: str = "cinelake.sqlite"
    movie_export_limit: int = 5000


class AppConfig(BaseModel):
    app_name: str = "cinelake"
    warehouse_dir: Path = Path("/workspace/spark-warehouse")
    raw_dir: Path = Path("/workspace/data/raw/ml-25m")
    lake_dir: Path = Path("/workspace/lake")
    export_dir: Path = Path("/workspace/exports")
    spark: SparkConfig = Field(default_factory=SparkConfig)
    movielens: MovieLensConfig = Field(default_factory=MovieLensConfig)
    serving: ServingConfig = Field(default_factory=ServingConfig)


def load_config(path: str | None = None) -> AppConfig:
    config_path = Path(path or os.environ.get("CINELAKE_CONFIG", "conf/local.yaml"))
    with config_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    return AppConfig.model_validate(data)
