from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cinelake.config import AppConfig
from cinelake.io.lake import overwrite_parquet, read_parquet
from cinelake.paths import gold, silver
from cinelake.quality.checks import assert_checks, require_non_empty
from cinelake.spark.session import create_spark


def movie_metrics(movies: DataFrame, ratings: DataFrame) -> DataFrame:
    rating_stats = ratings.groupBy("movie_id").agg(
        F.count("*").alias("rating_count"),
        F.avg("rating").alias("avg_rating"),
        F.stddev_pop("rating").alias("rating_stddev"),
        F.expr("percentile_approx(rating, 0.5)").alias("median_rating"),
        F.sum(F.when(F.col("rating") >= 4.0, 1).otherwise(0)).alias("liked_count"),
    )

    global_avg = ratings.agg(F.avg("rating").alias("global_avg")).collect()[0]["global_avg"]
    confidence_weight = F.lit(50.0)

    return (
        movies.join(rating_stats, "movie_id", "left")
        .fillna(
            {
                "rating_count": 0,
                "avg_rating": 0.0,
                "rating_stddev": 0.0,
                "median_rating": 0.0,
                "liked_count": 0,
            }
        )
        .withColumn("like_rate", F.col("liked_count") / F.greatest(F.col("rating_count"), F.lit(1)))
        .withColumn(
            "bayesian_rating",
            ((F.col("rating_count") * F.col("avg_rating")) + (confidence_weight * F.lit(float(global_avg))))
            / (F.col("rating_count") + confidence_weight),
        )
        .withColumn("popularity_score", F.log1p(F.col("rating_count")))
    )


def public_movies(metrics: DataFrame, config: AppConfig) -> DataFrame:
    return (
        metrics.where(F.col("rating_count") >= config.movielens.min_ratings_for_public_movie)
        .orderBy(F.desc("rating_count"), F.desc("bayesian_rating"), F.asc("title"))
        .limit(config.movielens.top_movie_limit)
        .select("movie_id")
    )


def top_movie_tags(movie_tags: DataFrame, public_movie_ids: DataFrame, config: AppConfig) -> DataFrame:
    tag_window = Window.partitionBy("movie_id").orderBy(F.desc("relevance"), F.asc("tag"))

    return (
        movie_tags.join(public_movie_ids, "movie_id", "inner")
        .withColumn("tag_rank", F.row_number().over(tag_window))
        .where(F.col("tag_rank") <= config.movielens.max_tags_per_movie)
        .select("movie_id", "tag_id", "tag", "relevance", "tag_rank")
    )


def similar_movies(top_tags: DataFrame, metrics: DataFrame, config: AppConfig) -> DataFrame:
    left = top_tags.select(
        F.col("movie_id"),
        F.col("tag_id"),
        F.col("relevance").alias("left_relevance"),
    )
    right = top_tags.select(
        F.col("movie_id").alias("similar_movie_id"),
        F.col("tag_id"),
        F.col("tag").alias("shared_tag"),
        F.col("relevance").alias("right_relevance"),
    )

    norms = top_tags.groupBy("movie_id").agg(
        F.sqrt(F.sum(F.col("relevance") * F.col("relevance"))).alias("vector_norm")
    )

    raw_similarity = (
        left.join(right, "tag_id", "inner")
        .where(F.col("movie_id") != F.col("similar_movie_id"))
        .groupBy("movie_id", "similar_movie_id")
        .agg(
            F.count("*").alias("shared_tag_count"),
            F.sum(F.col("left_relevance") * F.col("right_relevance")).alias("dot_product"),
            F.slice(
                F.array_sort(F.collect_set(F.col("shared_tag"))),
                1,
                8,
            ).alias("shared_tags"),
        )
        .where(F.col("shared_tag_count") >= 4)
    )

    scored = (
        raw_similarity.join(norms.select(F.col("movie_id"), F.col("vector_norm").alias("left_norm")), "movie_id")
        .join(
            norms.select(
                F.col("movie_id").alias("similar_movie_id"),
                F.col("vector_norm").alias("right_norm"),
            ),
            "similar_movie_id",
        )
        .withColumn("cosine_similarity", F.col("dot_product") / (F.col("left_norm") * F.col("right_norm")))
        .join(metrics.select("movie_id", F.col("bayesian_rating").alias("source_bayesian_rating")), "movie_id")
        .join(
            metrics.select(
                F.col("movie_id").alias("similar_movie_id"),
                F.col("title").alias("similar_title"),
                F.col("release_year").alias("similar_release_year"),
                F.col("rating_count").alias("similar_rating_count"),
                F.col("avg_rating").alias("similar_avg_rating"),
                F.col("bayesian_rating").alias("similar_bayesian_rating"),
                F.col("popularity_score").alias("similar_popularity_score"),
            ),
            "similar_movie_id",
        )
        .withColumn(
            "similarity_score",
            (F.col("cosine_similarity") * F.lit(0.82))
            + (F.col("similar_bayesian_rating") / F.lit(5.0) * F.lit(0.10))
            + (F.col("similar_popularity_score") / F.lit(12.0) * F.lit(0.08)),
        )
    )

    rank_window = Window.partitionBy("movie_id").orderBy(
        F.desc("similarity_score"), F.desc("shared_tag_count"), F.desc("similar_rating_count")
    )

    return (
        scored.withColumn("similarity_rank", F.row_number().over(rank_window))
        .where(F.col("similarity_rank") <= config.movielens.similar_movies_per_movie)
        .select(
            "movie_id",
            "similar_movie_id",
            "similarity_rank",
            "similarity_score",
            "cosine_similarity",
            "shared_tag_count",
            "shared_tags",
            "similar_title",
            "similar_release_year",
            "similar_rating_count",
            "similar_avg_rating",
        )
    )


def run(config: AppConfig) -> None:
    spark = create_spark(config, "build_gold")

    try:
        movies_df = read_parquet(spark, silver(config, "movies"))
        ratings_df = read_parquet(spark, silver(config, "ratings"))
        movie_tags_df = read_parquet(spark, silver(config, "movie_tag_profiles"))

        metrics_df = movie_metrics(movies_df, ratings_df)
        public_df = public_movies(metrics_df, config)
        top_tags_df = top_movie_tags(movie_tags_df, public_df, config)
        similar_df = similar_movies(top_tags_df, metrics_df, config)

        assert_checks(
            [
                require_non_empty(metrics_df, "gold.movie_metrics.non_empty"),
                require_non_empty(public_df, "gold.public_movies.non_empty"),
                require_non_empty(top_tags_df, "gold.top_movie_tags.non_empty"),
                require_non_empty(similar_df, "gold.similar_movies.non_empty"),
            ]
        )

        overwrite_parquet(metrics_df, gold(config, "movie_metrics"))
        overwrite_parquet(public_df, gold(config, "public_movies"))
        overwrite_parquet(top_tags_df, gold(config, "top_movie_tags"))
        overwrite_parquet(similar_df, gold(config, "similar_movies"))

        print("wrote gold tables")
    finally:
        spark.stop()
