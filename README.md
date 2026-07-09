# CineLake

Movie recommendation system with Apache Spark.

tldr; Spark exports compact product tables into SQLite. Node reads SQLite. React calls Node. (Frontend/API doesn't depend on live Spark job).


## Architecture

- Spark owns the data plane: ingestion, lake tables, profile generation, similarity, ALS model output, and serving exports.
- SQLite is used for local serving store so the demo behaves like a product without requiring RDS, Postgres, or always-on cloud infrastructure.
- The API and web app are thin serving layers.


### Layers & Transformations

**Bronze**

- Typed representation of source files.
- Minimal transformation.

**Silver**

Product/model tables:

- movies
- ratings
- tags
- movie genres
- movie tag profiles
- user genre profiles
- user tag profiles

This layer fixes names, dates, title parsing, genre explosion, and feature/profile generation.

**Gold**

Product/model tables:

- movie metrics
- public movie universe
- top movie tags
- similar movies
- similarity explanations
- ALS recommendations
- ALS factors

### Files structure

src/cinelake/
  Spark ingestion
  bronze/silver/gold lake jobs
  content-based movie similarity
  ALS collaborative filtering
  SQLite serving export
  lake stats/reporting
  quality checks
  lazy CLI command loading

apps/api/
  Node/Express API
  SQLite read model
  movie search
  movie detail
  similar movies
  taste simulator recommendations
  pipeline stats endpoint

apps/web/
  React/Vite UI
  movie explorer
  detail page
  similar movie display
  taste simulator
  pipeline stats panel


## Requirements

- Docker Desktop
- MovieLens 25M dataset downloaded by `make download-movielens`

## First run

```bash
make build
make download-movielens
make pipeline
make app-build
make verify-serving
make app-up
```

Open:

```text
Web: http://localhost:5173
API: http://localhost:4000/health
Spark UI during jobs: http://localhost:4040
```

## Individual pipeline commands

```bash
make ingest
make silver
make gold
make train-als
make export-serving
make lake-stats
```

## Output locations

```text
lake/bronze       raw typed Parquet tables
lake/silver       cleaned domain tables
lake/gold         product/model tables
exports/serving   SQLite DB for API
exports/reports   lake stats and metadata
```


## Common failures


**API cannot open SQLite database**

The API reads the serving database from:

```text
exports/serving/cinelake.sqlite
```

Run:

```bash
make export-serving
make verify-serving
make app-up
```
