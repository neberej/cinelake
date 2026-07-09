from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from cinelake.config import AppConfig
from cinelake.io.lake import read_parquet
from cinelake.paths import bronze, export_path, gold, silver
from cinelake.spark.session import create_spark

TABLES = {
    "bronze": ["ratings", "movies", "tags", "links", "genome_scores", "genome_tags"],
    "silver": [
        "movies",
        "ratings",
        "tags",
        "movie_genres",
        "movie_tag_profiles",
        "user_genre_profiles",
        "user_tag_profiles",
    ],
    "gold": [
        "movie_metrics",
        "public_movies",
        "top_movie_tags",
        "similar_movies",
        "als_user_recommendations",
        "als_movie_factors",
        "als_user_factors",
    ],
}


def _table_path(config: AppConfig, layer: str, table: str) -> Path:
    if layer == "bronze":
        return bronze(config, table)
    if layer == "silver":
        return silver(config, table)
    if layer == "gold":
        return gold(config, table)
    raise ValueError(f"unknown layer: {layer}")


def run(config: AppConfig) -> None:
    spark = create_spark(config, "lake_stats")
    results: list[dict[str, Any]] = []

    try:
        for layer, tables in TABLES.items():
            for table in tables:
                path = _table_path(config, layer, table)
                if not path.exists():
                    results.append({"layer": layer, "table": table, "exists": False, "rows": None})
                    continue
                df = read_parquet(spark, path)
                results.append({"layer": layer, "table": table, "exists": True, "rows": df.count()})

        report_dir = export_path(config, "reports")
        report_dir.mkdir(parents=True, exist_ok=True)
        report_path = report_dir / "lake-stats.json"
        report_path.write_text(json.dumps(results, indent=2), encoding="utf-8")

        for item in results:
            rows = "missing" if not item["exists"] else item["rows"]
            print(f"{item['layer']}.{item['table']}: {rows}")
        print(f"wrote {report_path}")
    finally:
        spark.stop()
