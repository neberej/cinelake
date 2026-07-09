from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cinelake.config import AppConfig
from cinelake.io.lake import read_parquet
from cinelake.paths import export_path, gold, serving_db
from cinelake.spark.session import create_spark


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _prepare_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()

    # Build the serving database as a single portable SQLite file.
    # Do not use WAL here: the API opens the DB from a read-only Docker mount,
    # and WAL mode can require sidecar -wal/-shm files at read time.
    conn = sqlite3.connect(path)
    conn.execute("PRAGMA journal_mode=DELETE")
    conn.execute("PRAGMA synchronous=OFF")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _create_schema(conn: sqlite3.Connection) -> None:
    conn.executescript(
        """
        CREATE TABLE movies (
          movie_id INTEGER PRIMARY KEY,
          title TEXT NOT NULL,
          normalized_title TEXT NOT NULL,
          release_year INTEGER,
          genres_json TEXT NOT NULL,
          imdb_id INTEGER,
          tmdb_id INTEGER,
          rating_count INTEGER NOT NULL,
          avg_rating REAL NOT NULL,
          median_rating REAL NOT NULL,
          bayesian_rating REAL NOT NULL,
          like_rate REAL NOT NULL,
          popularity_score REAL NOT NULL,
          top_tags_json TEXT NOT NULL
        );

        CREATE VIRTUAL TABLE movie_search USING fts5(
          title,
          normalized_title,
          tags
        );

        CREATE TABLE similar_movies (
          movie_id INTEGER NOT NULL,
          similar_movie_id INTEGER NOT NULL,
          similarity_rank INTEGER NOT NULL,
          similarity_score REAL NOT NULL,
          cosine_similarity REAL NOT NULL,
          shared_tag_count INTEGER NOT NULL,
          shared_tags_json TEXT NOT NULL,
          PRIMARY KEY (movie_id, similar_movie_id)
        );

        CREATE TABLE pipeline_stats (
          stat_key TEXT PRIMARY KEY,
          stat_value TEXT NOT NULL
        );

        CREATE INDEX idx_movies_title ON movies(normalized_title);
        CREATE INDEX idx_movies_rating_count ON movies(rating_count DESC);
        CREATE INDEX idx_similar_movie_id_rank ON similar_movies(movie_id, similarity_rank);
        """
    )


def _movie_export_df(metrics: DataFrame, public_movies: DataFrame, tags: DataFrame, limit: int) -> DataFrame:
    tag_arrays = tags.groupBy("movie_id").agg(
        F.collect_list(
            F.struct(
                F.col("tag_rank").alias("rank"),
                F.col("tag"),
                F.round(F.col("relevance"), 4).alias("relevance"),
            )
        ).alias("top_tags")
    )

    return (
        metrics.join(public_movies, "movie_id", "inner")
        .join(tag_arrays, "movie_id", "left")
        .orderBy(F.desc("rating_count"), F.desc("bayesian_rating"))
        .limit(limit)
        .select(
            "movie_id",
            "title",
            "normalized_title",
            "release_year",
            "genres",
            "imdb_id",
            "tmdb_id",
            "rating_count",
            F.round("avg_rating", 4).alias("avg_rating"),
            F.round("median_rating", 4).alias("median_rating"),
            F.round("bayesian_rating", 4).alias("bayesian_rating"),
            F.round("like_rate", 4).alias("like_rate"),
            F.round("popularity_score", 4).alias("popularity_score"),
            "top_tags",
        )
    )


def _insert_movies(conn: sqlite3.Connection, movies: DataFrame) -> int:
    rows = []
    search_rows = []
    for row in movies.toLocalIterator():
        tags = sorted([tag.asDict() for tag in row["top_tags"] or []], key=lambda item: item["rank"])
        tag_text = " ".join(item["tag"] for item in tags)
        rows.append(
            (
                int(row["movie_id"]),
                row["title"],
                row["normalized_title"],
                row["release_year"],
                _json(row["genres"] or []),
                row["imdb_id"],
                row["tmdb_id"],
                int(row["rating_count"]),
                float(row["avg_rating"]),
                float(row["median_rating"]),
                float(row["bayesian_rating"]),
                float(row["like_rate"]),
                float(row["popularity_score"]),
                _json(tags),
            )
        )
        search_rows.append((row["title"], row["normalized_title"], tag_text))

    conn.executemany(
        """
        INSERT INTO movies VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    conn.executemany("INSERT INTO movie_search(rowid, title, normalized_title, tags) VALUES (?, ?, ?, ?)",
                     [(rows[idx][0], *search_rows[idx]) for idx in range(len(rows))])
    return len(rows)


def _insert_similar(conn: sqlite3.Connection, similar: DataFrame) -> int:
    rows = []
    for row in similar.toLocalIterator():
        rows.append(
            (
                int(row["movie_id"]),
                int(row["similar_movie_id"]),
                int(row["similarity_rank"]),
                float(row["similarity_score"]),
                float(row["cosine_similarity"]),
                int(row["shared_tag_count"]),
                _json(row["shared_tags"] or []),
            )
        )

    conn.executemany(
        """
        INSERT INTO similar_movies VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        rows,
    )
    return len(rows)


def _insert_stats(conn: sqlite3.Connection, stats: dict[str, Any]) -> None:
    conn.executemany(
        "INSERT INTO pipeline_stats(stat_key, stat_value) VALUES (?, ?)",
        [(key, _json(value)) for key, value in stats.items()],
    )


def run(config: AppConfig) -> None:
    spark = create_spark(config, "export_serving")

    try:
        metrics = read_parquet(spark, gold(config, "movie_metrics"))
        public_movies = read_parquet(spark, gold(config, "public_movies"))
        top_tags = read_parquet(spark, gold(config, "top_movie_tags"))
        similar = read_parquet(spark, gold(config, "similar_movies"))

        movie_df = _movie_export_df(metrics, public_movies, top_tags, config.serving.movie_export_limit)
        exported_movie_ids = movie_df.select("movie_id")
        similar_df = similar.join(exported_movie_ids, "movie_id", "inner").join(
            exported_movie_ids.select(F.col("movie_id").alias("similar_movie_id")),
            "similar_movie_id",
            "inner",
        )

        db_path = serving_db(config)
        conn = _prepare_db(db_path)
        try:
            _create_schema(conn)
            movie_count = _insert_movies(conn, movie_df)
            similar_count = _insert_similar(conn, similar_df)

            stats = {
                "movie_count": movie_count,
                "similar_movie_count": similar_count,
                "source": "MovieLens 25M",
                "lake_dir": str(config.lake_dir),
                "db_path": str(db_path),
            }
            _insert_stats(conn, stats)
            conn.commit()
            conn.execute("PRAGMA optimize")
        finally:
            conn.close()

        report_dir = export_path(config, "reports")
        report_dir.mkdir(parents=True, exist_ok=True)
        (report_dir / "serving-export.json").write_text(
            _json({"db_path": str(db_path), "movie_count": movie_count, "similar_movie_count": similar_count}),
            encoding="utf-8",
        )
        print(f"wrote serving database: {db_path}")
    finally:
        spark.stop()
