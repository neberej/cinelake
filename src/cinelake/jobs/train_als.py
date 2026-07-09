from __future__ import annotations

from pyspark.sql import Window
from pyspark.sql import functions as F

from cinelake.config import AppConfig
from cinelake.io.lake import overwrite_parquet, read_parquet
from cinelake.paths import gold, silver
from cinelake.quality.checks import assert_checks, require_non_empty
from cinelake.spark.session import create_spark


def run(config: AppConfig) -> None:
    from pyspark.ml.recommendation import ALS

    spark = create_spark(config, "train_als")

    try:
        ratings = read_parquet(spark, silver(config, "ratings")).select("user_id", "movie_id", "rating")
        public_movies = read_parquet(spark, gold(config, "public_movies"))

        active_users = (
            ratings.groupBy("user_id")
            .agg(F.count("*").alias("rating_count"))
            .where(F.col("rating_count") >= config.movielens.als_min_user_ratings)
            .orderBy(F.desc("rating_count"))
            .limit(config.movielens.als_active_user_limit)
            .select("user_id")
        )

        training = ratings.join(active_users, "user_id", "inner").join(public_movies, "movie_id", "inner")

        als = ALS(
            userCol="user_id",
            itemCol="movie_id",
            ratingCol="rating",
            rank=32,
            maxIter=8,
            regParam=0.08,
            implicitPrefs=False,
            coldStartStrategy="drop",
            seed=7,
            nonnegative=True,
        )

        model = als.fit(training)
        recommendations = model.recommendForUserSubset(
            active_users, config.movielens.als_recommendations_per_user
        )

        exploded = recommendations.select("user_id", F.posexplode("recommendations").alias("idx", "rec"))
        user_recommendations = exploded.select(
            "user_id",
            (F.col("idx") + F.lit(1)).alias("recommendation_rank"),
            F.col("rec.movie_id").alias("movie_id"),
            F.col("rec.rating").alias("als_score"),
        )

        movie_factors = model.itemFactors.select(
            F.col("id").alias("movie_id"), F.col("features").alias("als_features")
        )
        user_factors = model.userFactors.select(
            F.col("id").alias("user_id"), F.col("features").alias("als_features")
        )

        assert_checks([require_non_empty(user_recommendations, "gold.als_user_recommendations.non_empty")])

        overwrite_parquet(user_recommendations, gold(config, "als_user_recommendations"))
        overwrite_parquet(movie_factors, gold(config, "als_movie_factors"))
        overwrite_parquet(user_factors, gold(config, "als_user_factors"))

        print("trained ALS and wrote recommendation tables")
    finally:
        spark.stop()
