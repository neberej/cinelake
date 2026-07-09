import React, { useEffect, useMemo, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { api } from './api.js';
import './styles.css';

function formatNumber(value) {
  return Number(value || 0).toLocaleString();
}

function Rating({ value, count }) {
  return (
    <span className="rating">
      <strong>{Number(value || 0).toFixed(2)}</strong>
      <span>{formatNumber(count)} ratings</span>
    </span>
  );
}

function TagList({ tags, limit = 5 }) {
  const visible = (tags || []).slice(0, limit);
  if (!visible.length) return null;

  return (
    <div className="tags">
      {visible.map((tag) => (
        <span key={tag.tag || tag}>{tag.tag || tag}</span>
      ))}
    </div>
  );
}

function Poster({ year, large = false }) {
  return (
    <div className={`poster ${large ? 'poster--large' : ''}`} aria-hidden="true">
      <span>{year || '—'}</span>
    </div>
  );
}

function MovieCard({ movie, onSelect, onAdd, isSeeded }) {
  return (
    <article className="movie-card">
      <button className="movie-main" onClick={() => onSelect(movie.movieId)}>
        <Poster year={movie.releaseYear} />
        <div className="movie-copy">
          <h3>{movie.title}</h3>
          <Rating value={movie.avgRating} count={movie.ratingCount} />
          <TagList tags={movie.topTags} limit={5} />
        </div>
      </button>

      <div className="movie-actions">
        <button
          className={`button button-primary ${isSeeded ? 'is-added' : ''}`}
          disabled={isSeeded}
          onClick={() => onAdd(movie)}
        >
          {isSeeded ? 'Added' : 'Add'}
        </button>
        <button className="button button-secondary" onClick={() => onSelect(movie.movieId)}>
          Similar
        </button>
      </div>
    </article>
  );
}

function SearchPanel({ onSelect, onAdd, seedIds }) {
  const [query, setQuery] = useState('saving');
  const [movies, setMovies] = useState([]);
  const [error, setError] = useState('');

  useEffect(() => {
    let cancelled = false;

    const run = async () => {
      setError('');
      try {
        const payload = query.trim() ? await api.searchMovies(query) : await api.popularMovies();
        if (!cancelled) setMovies((payload.movies || []).slice(0, 4));
      } catch (err) {
        if (!cancelled) setError('Could not load movies.');
      }
    };

    const id = setTimeout(run, 180);
    return () => {
      cancelled = true;
      clearTimeout(id);
    };
  }, [query]);

  return (
    <section className="panel explore-panel">
      <div className="panel-head">
        <div>
          <p className="eyebrow">Movies</p>
          <h2>Search movies</h2>
        </div>

        <label className="search-box">
          <span>Search</span>
          <input
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            placeholder="Heat, Alien, Parasite"
          />
        </label>
      </div>

      {error ? <p className="error">{error}</p> : null}

      <div className="movie-grid">
        {movies.map((movie) => (
          <MovieCard
            key={movie.movieId}
            movie={movie}
            onSelect={onSelect}
            onAdd={onAdd}
            isSeeded={seedIds.has(movie.movieId)}
          />
        ))}
      </div>
    </section>
  );
}

function TastePanel({ seeds, onRemove, onSelect }) {
  const [mode, setMode] = useState('balanced');
  const [recommendations, setRecommendations] = useState([]);
  const [error, setError] = useState('');

  const seedIds = useMemo(() => seeds.map((movie) => movie.movieId), [seeds]);

  useEffect(() => {
    let cancelled = false;

    const run = async () => {
      setError('');
      if (!seedIds.length) {
        setRecommendations([]);
        return;
      }

      try {
        const payload = await api.tasteRecommendations(seedIds, mode);
        if (!cancelled) setRecommendations(payload.recommendations || []);
      } catch (err) {
        if (!cancelled) setError(err.message);
      }
    };

    run();
    return () => {
      cancelled = true;
    };
  }, [seedIds.join(','), mode]);

  return (
    <section className="panel taste-panel">
      <div className="panel-head stacked">
        <div>
          <p className="eyebrow">Taste</p>
          <h2>Seed movies</h2>
          <p className="muted">{seeds.length}/10 movies selected</p>
        </div>

        <select value={mode} onChange={(event) => setMode(event.target.value)}>
          <option value="safe">Safe</option>
          <option value="balanced">Balanced</option>
          <option value="weird">Weird</option>
        </select>
      </div>

      <div className="seed-list">
        {seeds.length ? (
          seeds.map((movie) => (
            <button className="seed" key={movie.movieId} onClick={() => onRemove(movie.movieId)}>
              <span>{movie.normalizedTitle || movie.title}</span>
              <strong>×</strong>
            </button>
          ))
        ) : (
          <p className="empty-copy">Add a few movies to build recommendations.</p>
        )}
      </div>

      {error ? <p className="error">{error}</p> : null}

      <div className="recommendation-block">
        <h3>Recommendations</h3>

        {recommendations.length ? (
          <div className="recommendations">
            {recommendations.slice(0, 8).map((item) => (
              <button key={item.movie.movieId} className="recommendation" onClick={() => onSelect(item.movie.movieId)}>
                <strong>{item.movie.title}</strong>
                <span>{item.sharedTags.slice(0, 4).join(', ')}</span>
              </button>
            ))}
          </div>
        ) : (
          <p className="empty-copy">Pick atleast one seed movie.</p>
        )}
      </div>
    </section>
  );
}

function SimilarPanel({ movieId, onSelect }) {
  const [movie, setMovie] = useState(null);
  const [similar, setSimilar] = useState([]);
  const [error, setError] = useState('');

  useEffect(() => {
    if (!movieId) return;

    let cancelled = false;

    const run = async () => {
      setError('');
      try {
        const [moviePayload, similarPayload] = await Promise.all([api.movie(movieId), api.similar(movieId)]);
        if (!cancelled) {
          setMovie(moviePayload.movie);
          setSimilar(similarPayload.similar || []);
        }
      } catch (err) {
        if (!cancelled) setError(err.message);
      }
    };

    run();
    return () => {
      cancelled = true;
    };
  }, [movieId]);

  if (!movieId) {
    return (
      <section className="panel similar-panel">
        <p className="eyebrow">Similar</p>
        <h2>Select a movie</h2>
        <p className="empty-copy">Click a movie or the Similar button.</p>
      </section>
    );
  }

  if (error) return <section className="panel similar-panel error">{error}</section>;
  if (!movie) return <section className="panel similar-panel">Loading...</section>;

  return (
    <section className="panel similar-panel">
      <div className="selected-movie">
        <Poster year={movie.releaseYear} large />
        <div>
          <p className="eyebrow">Similar to</p>
          <h2>{movie.title}</h2>
          <Rating value={movie.avgRating} count={movie.ratingCount} />
          <p className="muted">
            Bayesian {Number(movie.bayesianRating || 0).toFixed(2)} · Like rate{' '}
            {(Number(movie.likeRate || 0) * 100).toFixed(1)}%
          </p>
        </div>
      </div>

      <TagList tags={movie.topTags} limit={8} />

      <div className="similar-head">
        <h3>Similar movies</h3>
        <span>{similar.length}</span>
      </div>

      <div className="similar-list">
        {similar.map((item) => (
          <button className="similar-row" key={item.similarMovieId} onClick={() => onSelect(item.similarMovieId)}>
            <span className="rank">{item.rank}</span>
            <span className="similar-name">{item.movie.title}</span>
            <strong>{Number(item.similarityScore).toFixed(3)}</strong>
          </button>
        ))}
      </div>
    </section>
  );
}

function App() {
  const [selectedMovieId, setSelectedMovieId] = useState(null);
  const [seeds, setSeeds] = useState([]);

  const seedIds = useMemo(() => new Set(seeds.map((movie) => movie.movieId)), [seeds]);

  const addSeed = (movie) => {
    setSeeds((current) => {
      if (current.some((item) => item.movieId === movie.movieId)) return current;
      return [...current, movie].slice(0, 10);
    });
  };

  const removeSeed = (movieId) => {
    setSeeds((current) => current.filter((item) => item.movieId !== movieId));
  };

  return (
    <main className="app-shell">
      <header className="app-header">
        <div>
          <h1>CineLake</h1>
          <p>Movie taste and similarity built from the Spark pipeline.</p>
        </div>
      </header>

      <div className="workspace">
        <TastePanel seeds={seeds} onRemove={removeSeed} onSelect={setSelectedMovieId} />
        <SearchPanel onSelect={setSelectedMovieId} onAdd={addSeed} seedIds={seedIds} />
        <SimilarPanel movieId={selectedMovieId} onSelect={setSelectedMovieId} />
      </div>
    </main>
  );
}

createRoot(document.getElementById('root')).render(<App />);