from __future__ import annotations

import typer

from cinelake.config import load_config

app = typer.Typer(no_args_is_help=True)


@app.command("ingest-movielens")
def ingest_movielens_command() -> None:
    from cinelake.jobs import ingest_movielens

    ingest_movielens.run(load_config())


@app.command("build-silver")
def build_silver_command() -> None:
    from cinelake.jobs import build_silver

    build_silver.run(load_config())


@app.command("build-gold")
def build_gold_command() -> None:
    from cinelake.jobs import build_gold

    build_gold.run(load_config())


@app.command("train-als")
def train_als_command() -> None:
    from cinelake.jobs import train_als

    train_als.run(load_config())


@app.command("export-serving")
def export_serving_command() -> None:
    from cinelake.jobs import export_serving

    export_serving.run(load_config())


@app.command("lake-stats")
def lake_stats_command() -> None:
    from cinelake.jobs import lake_stats

    lake_stats.run(load_config())
