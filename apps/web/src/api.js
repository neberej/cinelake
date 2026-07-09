const API_BASE_URL = import.meta.env.VITE_API_BASE_URL || '/api';

async function request(path, options = {}) {
  const response = await fetch(`${API_BASE_URL}${path}`, {
    headers: {
      'content-type': 'application/json',
      ...(options.headers || {})
    },
    ...options
  });

  if (!response.ok) {
    const payload = await response.json().catch(() => ({}));
    throw new Error(payload.message || payload.error || `Request failed: ${response.status}`);
  }

  return response.json();
}

export const api = {
  health: () => request('/health'),
  searchMovies: (query) => request(`/movies?query=${encodeURIComponent(query)}&limit=20`),
  popularMovies: () => request('/movies?limit=20'),
  movie: (movieId) => request(`/movies/${movieId}`),
  similar: (movieId) => request(`/movies/${movieId}/similar?limit=12`),
  tasteRecommendations: (movieIds, mode) =>
    request('/taste/recommendations', {
      method: 'POST',
      body: JSON.stringify({ movieIds, mode })
    }),
  pipelineStats: () => request('/pipeline/stats')
};
