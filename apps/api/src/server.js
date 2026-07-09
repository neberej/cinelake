import cors from 'cors';
import express from 'express';
import helmet from 'helmet';
import { z } from 'zod';
import { dbHealth, getDb } from './db.js';
import { mapMovie, mapSimilar, parseJson } from './mapper.js';

const app = express();
const port = Number(process.env.PORT || 4000);

app.use(helmet({ crossOriginResourcePolicy: false }));
app.use(cors());
app.use(express.json({ limit: '128kb' }));

app.get('/health', (_req, res) => {
  const health = dbHealth();
  res.status(health.ok ? 200 : 503).json(health);
});

app.get('/movies', (req, res) => {
  const db = getDb();
  const query = String(req.query.query || '').trim();
  const limit = Math.min(Number(req.query.limit || 20), 50);

  if (!query) {
    const rows = db
      .prepare(
        `SELECT * FROM movies
         ORDER BY rating_count DESC, bayesian_rating DESC
         LIMIT ?`
      )
      .all(limit);
    res.json({ movies: rows.map(mapMovie) });
    return;
  }

  const ftsQuery = query
    .replace(/[^a-zA-Z0-9\s]/g, ' ')
    .trim()
    .split(/\s+/)
    .filter(Boolean)
    .map((term) => `${term}*`)
    .join(' AND ');

  const rows = db
    .prepare(
      `SELECT m.*
       FROM movie_search s
       JOIN movies m ON m.movie_id = s.rowid
       WHERE movie_search MATCH ?
       ORDER BY bm25(movie_search), m.rating_count DESC
       LIMIT ?`
    )
    .all(ftsQuery || query, limit);

  res.json({ movies: rows.map(mapMovie) });
});

app.get('/movies/:movieId', (req, res) => {
  const movieId = Number(req.params.movieId);
  const row = getDb().prepare('SELECT * FROM movies WHERE movie_id = ?').get(movieId);
  if (!row) {
    res.status(404).json({ error: 'movie_not_found' });
    return;
  }
  res.json({ movie: mapMovie(row) });
});

app.get('/movies/:movieId/similar', (req, res) => {
  const movieId = Number(req.params.movieId);
  const limit = Math.min(Number(req.query.limit || 12), 24);
  const rows = getDb()
    .prepare(
      `SELECT
         sm.movie_id AS source_movie_id,
         sm.similar_movie_id,
         sm.similarity_rank,
         sm.similarity_score,
         sm.cosine_similarity,
         sm.shared_tag_count,
         sm.shared_tags_json,
         m.*
       FROM similar_movies sm
       JOIN movies m ON m.movie_id = sm.similar_movie_id
       WHERE sm.movie_id = ?
       ORDER BY sm.similarity_rank
       LIMIT ?`
    )
    .all(movieId, limit);
  res.json({ similar: rows.map(mapSimilar) });
});

const TasteRequest = z.object({
  movieIds: z.array(z.number().int().positive()).min(1).max(10),
  mode: z.enum(['safe', 'balanced', 'weird']).default('balanced')
});

const RANKING_WEIGHTS = {
  safe: {
    similarity: 0.72,
    popularity: 0.18,
    rating: 0.10
  },
  balanced: {
    similarity: 0.80,
    popularity: 0.10,
    rating: 0.10
  },
  weird: {
    similarity: 0.84,
    popularity: -0.06,
    rating: 0.10
  }
};
// Request-time ranking only. Spark owns candidate generation.
function scoreCandidate(row, mode) {
  const weights = RANKING_WEIGHTS[mode] ?? RANKING_WEIGHTS.balanced;

  return (
    row.similarity_score * weights.similarity +
    (Math.log1p(row.rating_count) / 12) * weights.popularity +
    (row.bayesian_rating / 5) * weights.rating
  );
}

app.post('/taste/recommendations', (req, res) => {
  const parsed = TasteRequest.safeParse(req.body);
  if (!parsed.success) {
    res.status(400).json({ error: 'invalid_request', details: parsed.error.flatten() });
    return;
  }

  const { movieIds, mode } = parsed.data;
  const db = getDb();
  const placeholders = movieIds.map(() => '?').join(',');
  const rows = db
    .prepare(
      `SELECT
         sm.movie_id AS source_movie_id,
         sm.similar_movie_id,
         sm.similarity_rank,
         sm.similarity_score,
         sm.cosine_similarity,
         sm.shared_tag_count,
         sm.shared_tags_json,
         m.*
       FROM similar_movies sm
       JOIN movies m ON m.movie_id = sm.similar_movie_id
       WHERE sm.movie_id IN (${placeholders})
         AND sm.similar_movie_id NOT IN (${placeholders})`
    )
    .all(...movieIds, ...movieIds);

  const byMovie = new Map();
  for (const row of rows) {
    const existing = byMovie.get(row.similar_movie_id) || {
      row,
      score: 0,
      matchedSeeds: new Set(),
      sharedTags: new Set()
    };
    existing.score += scoreCandidate(row, mode);
    existing.matchedSeeds.add(row.source_movie_id);
    for (const tag of parseJson(row.shared_tags_json, [])) existing.sharedTags.add(tag);
    byMovie.set(row.similar_movie_id, existing);
  }

  const recommendations = [...byMovie.values()]
    .map((item) => ({
      movie: mapMovie(item.row),
      score: Number(item.score.toFixed(4)),
      matchedSeedCount: item.matchedSeeds.size,
      sharedTags: [...item.sharedTags].slice(0, 8)
    }))
    .sort((a, b) => b.score - a.score || b.matchedSeedCount - a.matchedSeedCount)
    .slice(0, 20);

  res.json({ recommendations });
});

app.get('/pipeline/stats', (_req, res) => {
  const rows = getDb().prepare('SELECT stat_key, stat_value FROM pipeline_stats ORDER BY stat_key').all();
  const stats = Object.fromEntries(rows.map((row) => [row.stat_key, parseJson(row.stat_value, row.stat_value)]));
  res.json({ stats });
});

app.use((error, _req, res, _next) => {
  res.status(500).json({ error: 'internal_error', message: error.message });
});

app.listen(port, () => {
  console.log(`cinelake-api listening on :${port}`);
});
