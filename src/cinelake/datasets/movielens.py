from __future__ import annotations

from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

RATINGS_SCHEMA = StructType(
    [
        StructField("userId", IntegerType(), nullable=False),
        StructField("movieId", IntegerType(), nullable=False),
        StructField("rating", DoubleType(), nullable=False),
        StructField("timestamp", LongType(), nullable=False),
    ]
)

MOVIES_SCHEMA = StructType(
    [
        StructField("movieId", IntegerType(), nullable=False),
        StructField("title", StringType(), nullable=False),
        StructField("genres", StringType(), nullable=False),
    ]
)

TAGS_SCHEMA = StructType(
    [
        StructField("userId", IntegerType(), nullable=False),
        StructField("movieId", IntegerType(), nullable=False),
        StructField("tag", StringType(), nullable=True),
        StructField("timestamp", LongType(), nullable=False),
    ]
)

LINKS_SCHEMA = StructType(
    [
        StructField("movieId", IntegerType(), nullable=False),
        StructField("imdbId", IntegerType(), nullable=True),
        StructField("tmdbId", IntegerType(), nullable=True),
    ]
)

GENOME_SCORES_SCHEMA = StructType(
    [
        StructField("movieId", IntegerType(), nullable=False),
        StructField("tagId", IntegerType(), nullable=False),
        StructField("relevance", DoubleType(), nullable=False),
    ]
)

GENOME_TAGS_SCHEMA = StructType(
    [
        StructField("tagId", IntegerType(), nullable=False),
        StructField("tag", StringType(), nullable=False),
    ]
)

RAW_TABLES = {
    "ratings": ("ratings.csv", RATINGS_SCHEMA),
    "movies": ("movies.csv", MOVIES_SCHEMA),
    "tags": ("tags.csv", TAGS_SCHEMA),
    "links": ("links.csv", LINKS_SCHEMA),
    "genome_scores": ("genome-scores.csv", GENOME_SCORES_SCHEMA),
    "genome_tags": ("genome-tags.csv", GENOME_TAGS_SCHEMA),
}
