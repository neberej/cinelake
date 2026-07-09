from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cinelake.config import AppConfig
from cinelake.io.lake import overwrite_parquet, read_parquet
from cinelake.paths import bronze, silver
from cinelake.quality.checks import assert_checks, require_no_nulls, require_non_empty
from cinelake.spark.session import create_spark


def clean_movies(movies: DataFrame, links: DataFrame) -> DataFrame:
    parsed_year = F.regexp_extract(F.col("title"), r"\((\d{4})\)\s*$", 1)
    normalized_title = F.trim(F.regexp_replace(F.col("title"), r"\s*\(\d{4}\)\s*$", ""))

    return (
        movies.join(links, "movieId", "left")
        .select(
            F.col("movieId").alias("movie_id"),
            F.col("title"),
            normalized_title.alias("normalized_title"),
            F.when(parsed_year != "", parsed_year.cast("int")).alias("release_year"),
            F.split(F.col("genres"), "\\|").alias("genres"),
            F.col("imdbId").cast("int").alias("imdb_id"),
            F.col("tmdbId").cast("int").alias("tmdb_id"),
        )
        .withColumn("has_genres", ~F.array_contains(F.col("genres"), "(no genres listed)"))
    )


def clean_ratings(ratings: DataFrame) -> DataFrame:
    rated_at = F.to_timestamp(F.from_unixtime(F.col("timestamp")))

    return (
        ratings.select(
            F.col("userId").alias("user_id"),
            F.col("movieId").alias("movie_id"),
            F.col("rating").cast("double").alias("rating"),
            rated_at.alias("rated_at"),
        )
        .where(F.col("rating").between(0.5, 5.0))
        .withColumn("rated_date", F.to_date("rated_at"))
        .withColumn("rated_year", F.year("rated_at"))
        .withColumn("rated_month", F.month("rated_at"))
    )


def clean_tags(tags: DataFrame) -> DataFrame:
    tagged_at = F.to_timestamp(F.from_unixtime(F.col("timestamp")))

    return (
        tags.select(
            F.col("userId").alias("user_id"),
            F.col("movieId").alias("movie_id"),
            F.trim(F.lower(F.col("tag"))).alias("tag"),
            tagged_at.alias("tagged_at"),
        )
        .where(F.col("tag").isNotNull() & (F.length("tag") > 0))
        .withColumn("tagged_date", F.to_date("tagged_at"))
    )


def movie_genres(movies: DataFrame) -> DataFrame:
    return (
        movies.select("movie_id", F.explode("genres").alias("genre"))
        .where(F.col("genre") != "(no genres listed)")
        .dropDuplicates(["movie_id", "genre"])
    )


def movie_tag_profiles(genome_scores: DataFrame, genome_tags: DataFrame) -> DataFrame:
    return (
        genome_scores.join(genome_tags, "tagId", "inner")
        .select(
            F.col("movieId").alias("movie_id"),
            F.col("tagId").alias("tag_id"),
            F.lower(F.trim(F.col("tag"))).alias("tag"),
            F.col("relevance").cast("double").alias("relevance"),
        )
        .where(F.col("relevance") > 0)
    )


def user_genre_profiles(ratings: DataFrame, movie_genres_df: DataFrame) -> DataFrame:
    return (
        ratings.join(movie_genres_df, "movie_id", "inner")
        .groupBy("user_id", "genre")
        .agg(
            F.count("*").alias("rating_count"),
            F.avg("rating").alias("avg_rating"),
            F.sum(F.when(F.col("rating") >= 4.0, 1).otherwise(0)).alias("liked_count"),
        )
        .where(F.col("rating_count") >= 3)
        .withColumn("like_rate", F.col("liked_count") / F.col("rating_count"))
    )


def user_tag_profiles(tags: DataFrame) -> DataFrame:
    tag_scores = (
        tags.groupBy("user_id", "tag")
        .agg(
            F.count("*").alias("tag_count"),
            F.max("tagged_at").alias("last_tagged_at"),
        )
        .where(F.col("tag_count") >= 1)
    )

    rank_window = Window.partitionBy("user_id").orderBy(F.desc("tag_count"), F.desc("last_tagged_at"), F.asc("tag"))
    return (
        tag_scores.withColumn("tag_rank", F.row_number().over(rank_window))
        .where(F.col("tag_rank") <= 50)
        .select("user_id", "tag", "tag_count", "last_tagged_at", "tag_rank")
    )


def run(config: AppConfig) -> None:
    spark = create_spark(config, "build_silver")

    try:
        raw_movies = read_parquet(spark, bronze(config, "movies"))
        raw_ratings = read_parquet(spark, bronze(config, "ratings"))
        raw_tags = read_parquet(spark, bronze(config, "tags"))
        raw_links = read_parquet(spark, bronze(config, "links"))
        raw_genome_scores = read_parquet(spark, bronze(config, "genome_scores"))
        raw_genome_tags = read_parquet(spark, bronze(config, "genome_tags"))

        movies_df = clean_movies(raw_movies, raw_links)
        ratings_df = clean_ratings(raw_ratings)
        tags_df = clean_tags(raw_tags)
        genres_df = movie_genres(movies_df)
        movie_tags_df = movie_tag_profiles(raw_genome_scores, raw_genome_tags)
        user_genres_df = user_genre_profiles(ratings_df, genres_df)
        user_tags_df = user_tag_profiles(tags_df)

        assert_checks(
            [
                require_non_empty(movies_df, "silver.movies.non_empty"),
                require_no_nulls(movies_df, ["movie_id", "title"], "silver.movies.required"),
                require_non_empty(ratings_df, "silver.ratings.non_empty"),
                require_no_nulls(ratings_df, ["user_id", "movie_id", "rating"], "silver.ratings.required"),
                require_non_empty(movie_tags_df, "silver.movie_tag_profiles.non_empty"),
            ]
        )

        overwrite_parquet(movies_df, silver(config, "movies"))
        overwrite_parquet(ratings_df, silver(config, "ratings"), partition_by=["rated_year"])
        overwrite_parquet(tags_df, silver(config, "tags"))
        overwrite_parquet(genres_df, silver(config, "movie_genres"))
        overwrite_parquet(movie_tags_df, silver(config, "movie_tag_profiles"))
        overwrite_parquet(user_genres_df, silver(config, "user_genre_profiles"))
        overwrite_parquet(user_tags_df, silver(config, "user_tag_profiles"))

        print("wrote silver tables")
    finally:
        spark.stop()
