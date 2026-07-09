.PHONY: build shell format test download-movielens ingest silver gold train-als export-serving verify-serving lake-stats pipeline app-build app-up app-down clean

build:
	docker compose build dev

shell:
	docker compose run --rm dev

format:
	docker compose run --rm dev ruff check --fix src tests

download-movielens:
	docker compose run --rm dev bash scripts/download_movielens.sh

ingest:
	docker compose run --rm dev cinelake ingest-movielens

silver:
	docker compose run --rm dev cinelake build-silver

gold:
	docker compose run --rm dev cinelake build-gold

train-als:
	docker compose run --rm dev cinelake train-als

export-serving:
	docker compose run --rm dev cinelake export-serving

lake-stats:
	docker compose run --rm dev cinelake lake-stats

pipeline: ingest silver gold train-als export-serving lake-stats

app-build:
	docker compose build api web

app-up:
	docker compose up api web

app-down:
	docker compose down

web-dev-up:
	docker compose --profile dev up api web-dev

clean:
	rm -rf lake exports tmp spark-warehouse metastore_db derby.log
