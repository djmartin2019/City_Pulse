import os
from datetime import date
from typing import Annotated

import typer

from city_pulse.bronze import run_bronze_pipeline
from city_pulse.settings import NYC311_Q1_2025
from city_pulse.silver import run_silver_pipeline

app = typer.Typer(
    no_args_is_help=True,
    help="Extract and transform NYC 311 data.",
)

EXTRACT = NYC311_Q1_2025


@app.command("extract-bronze")
def extract_bronze() -> None:
    """Extract the configured Bronze dataset."""

    manifest = run_bronze_pipeline(
        extract=EXTRACT,
    )

    typer.echo("Bronze extraction complete")
    typer.echo(f"Records: {manifest['record_count']:,}")
    typer.echo(f"Pages: {manifest['page_count']:,}")


@app.command("build-silver")
def build_silver(
    replace: Annotated[
        bool,
        typer.Option(help=("Replace an existing derived Silver artifact.")),
    ] = False,
) -> None:
    """Build Silver from the configured Bronze extract."""

    manifest = run_silver_pipeline(
        extract=EXTRACT,
        replace=replace,
    )

    typer.echo("Silver build complete")
    typer.echo(f"Records: {manifest['silver_record_count']:,}")


@app.command("run-all")
def run_all() -> None:
    """Run Bronze extraction followed by Silver build."""

    run_bronze_pipeline(extract=EXTRACT)

    run_silver_pipeline(extract=EXTRACT, replace=False)


if __name__ == "__main__":
    app()
