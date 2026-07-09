export function parseJson(value, fallback) {
  if (!value) return fallback;
  try {
    return JSON.parse(value);
  } catch {
    return fallback;
  }
}

export function mapMovie(row) {
  if (!row) return null;
  return {
    movieId: row.movie_id,
    title: row.title,
    normalizedTitle: row.normalized_title,
    releaseYear: row.release_year,
    genres: parseJson(row.genres_json, []),
    imdbId: row.imdb_id,
    tmdbId: row.tmdb_id,
    ratingCount: row.rating_count,
    avgRating: row.avg_rating,
    medianRating: row.median_rating,
    bayesianRating: row.bayesian_rating,
    likeRate: row.like_rate,
    popularityScore: row.popularity_score,
    topTags: parseJson(row.top_tags_json, [])
  };
}

export function mapSimilar(row) {
  return {
    movieId: row.source_movie_id ?? row.movie_id,
    similarMovieId: row.similar_movie_id,
    rank: row.similarity_rank,
    similarityScore: row.similarity_score,
    cosineSimilarity: row.cosine_similarity,
    sharedTagCount: row.shared_tag_count,
    sharedTags: parseJson(row.shared_tags_json, []),
    movie: mapMovie(row)
  };
}
