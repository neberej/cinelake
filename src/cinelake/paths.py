from __future__ import annotations

from pathlib import Path

from cinelake.config import AppConfig


def bronze(config: AppConfig, table: str) -> Path:
    return config.lake_dir / "bronze" / table


def silver(config: AppConfig, table: str) -> Path:
    return config.lake_dir / "silver" / table


def gold(config: AppConfig, table: str) -> Path:
    return config.lake_dir / "gold" / table


def export_path(config: AppConfig, *parts: str) -> Path:
    return config.export_dir.joinpath(*parts)


def serving_db(config: AppConfig) -> Path:
    return export_path(config, "serving", config.serving.db_name)
