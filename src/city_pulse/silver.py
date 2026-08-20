from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

from city_pulse.bronze import load_bronze_extract
from city_pulse.paths import silver_manifest, silver_requests
from city_pulse.settings import ExtractSpec


def clean_text(column: str) -> pl.Expr:
    return pl.col(column).cast(pl.String).str.strip_chars().replace("", None)


def parse_datetime(column: str) -> pl.Expr:
    return pl.col(column).cast(pl.String).str.to_datetime(strict=False)


def transform_requests(
    bronze: pl.DataFrame,
) -> pl.DataFrame:
    """
    Transform raw NYC 311 requests into analysis-ready,
    request-grain Silver table.
    """

    #  Select and type analytical columns
    silver = bronze.select(
        # Identity
        clean_text("unique_key").alias("unique_key"),
        # Time
        parse_datetime("created_date").alias("created_at"),
        parse_datetime("closed_date").alias("closed_at"),
        parse_datetime("due_date").alias("due_at"),
        parse_datetime("resolution_action_updated_date").alias("resolution_updated_at"),
        # Request classification
        clean_text("agency").alias("agency"),
        clean_text("agency_name").alias("agency_name"),
        clean_text("complaint_type").alias("complaint_type"),
        clean_text("descriptor").alias("descriptor"),
        clean_text("location_type").alias("location_type"),
        # Lifecycle
        clean_text("status").alias("status_raw"),
        clean_text("resolution_description").alias("resolution_description"),
        # Geography
        clean_text("borough").alias("borough_raw"),
        clean_text("incident_zip").alias("incident_zip"),
        clean_text("city").alias("city"),
        clean_text("community_board").alias("community_board"),
        pl.col("latitude").cast(pl.Float64, strict=False).alias("latitude"),
        pl.col("longitude").cast(pl.Float64, strict=False).alias("longitude"),
        # Intake
        clean_text("open_data_channel_type").alias("intake_channel"),
    )

    """
    Standardize categories conservatively
    Standardize fields whose meanings are clear. Do not aggressively clean complaint types and descriptors yet—you could accidentally merge distinct source categories.

    Retain three useful concepts:
    borough_raw           Original source value
    borough_standardized  Consistently formatted value
    borough_clean         Analytical value, with semantic missingness as null
    """

    borough_standardized = pl.col("borough_raw").str.to_uppercase()

    status_standardized = pl.col("status_raw").str.to_uppercase()

    silver = silver.with_columns(
        borough_standardized.alias("borough_standardized"),
        status_standardized.alias("status"),
        pl.col("intake_channel").str.to_uppercase().alias("intake_channel"),
    )

    borough_missing_labels = [
        "UNSPECIFIED",
        "UNKNOWN",
        "N/A",
    ]

    silver = silver.with_columns(
        pl.when(pl.col("borough_standardized").is_in(borough_missing_labels))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(pl.col("borough_standardized"))
        .alias("borough_clean"),
        (
            pl.col("borough_standardized").is_not_null()
            & ~pl.col("borough_standardized").is_in(borough_missing_labels)
        ).alias("has_known_borough"),
    )

    """
    Create temporal features

    These are derived directly from `created_at`

    Retain both the weekday name and number:
    - Name is convenient for display.
    - Number makes chronological sorting easier.
    """

    silver = silver.with_columns(
        pl.col("created_at").dt.date().alias("created_date"),
        pl.col("created_at").dt.hour().alias("created_hour"),
        pl.col("created_at").dt.weekday().alias("created_weekday_number"),
        pl.col("created_at").dt.strftime("%A").alias("created_weekday"),
        pl.col("created_at").dt.strftime("%Y-%m").alias("created_month"),
    )

    """
    Create lifecycle evidence
    Do not immediately create one authoritative `is_closed` column. First preserve the different pieces of evidence.

    This preserves invalid negative durations in `resolution_hours_raw` while preventing them from contaminating `resolution_hours`.
    """

    silver = silver.with_columns(
        pl.col("closed_at").is_not_null().alias("has_closed_at"),
        (pl.col("status") == "CLOSED").alias("status_says_closed"),
        ((pl.col("closed_at") - pl.col("created_at")).dt.total_minutes() / 60.0).alias(
            "resolution_hours_raw"
        ),
    )

    silver = silver.with_columns(
        (
            pl.col("resolution_hours_raw").is_not_null()
            & (pl.col("resolution_hours_raw") >= 0)
        ).alias("has_valid_resolution"),
        pl.when(pl.col("resolution_hours_raw") >= 0)
        .then(pl.col("resolution_hours_raw"))
        .otherwise(None)
        .alias("resolution_hours"),
    )

    """
    is_closed Definition:

    A request is classified as closed when it has a non-null closure
    timestamp that is not earlier than its creation timestamp.
    """

    silver = silver.with_columns(pl.col("has_valid_resolution").alias("is_closed"))

    return silver


def validate_requests(
    silver: pl.DataFrame,
    *,
    expected_rows: int,
    start_at: datetime,
    end_at: datetime,
) -> dict[str, int]:
    """
    Validate structural requirements for the Silver table.

    Returns quality metrics for the Silver manifest.
    """

    if silver.height != expected_rows:
        raise ValueError(f"Expected {expected_rows:,} rows, found {silver.height:,}")

    null_keys = silver["unique_key"].null_count()

    if null_keys:
        raise ValueError(f"Found {null_keys:,} null unique keys")

    distinct_keys = silver["unique_key"].n_unique()

    if distinct_keys != silver.height:
        raise ValueError(
            "unique_key does not match the expected grain: "
            f"{distinct_keys:,} distinct keys across "
            f"{silver.height:,} rows"
        )

    null_created_at = silver["created_at"].null_count()

    if null_created_at:
        raise ValueError(f"Found {null_created_at:,} invalid created_at values")

    outside_period = silver.filter(
        (pl.col("created_at") < start_at) | (pl.col("created_at") >= end_at)
    ).height

    if outside_period:
        raise ValueError(
            f"Found {outside_period:,} records outside the requested extraction period"
        )

    negative_resolution_count = silver.filter(pl.col("resolution_hours_raw") < 0).height

    closure_disagreement_count = silver.filter(
        pl.col("has_closed_at") != pl.col("status_says_closed")
    ).height

    return {
        "row_count": silver.height,
        "distinct_unique_keys": distinct_keys,
        "negative_resolution_count": negative_resolution_count,
        "closure_disagreement_count": closure_disagreement_count,
        "unknown_borough_count": silver.filter(~pl.col("has_known_borough")).height,
    }


def write_silver(
    silver: pl.DataFrame,
    output_path: Path,
    *,
    replace: bool = False,
) -> None:
    """
    Atomically write a validated Silver table.
    """

    if output_path.exists() and not replace:
        raise FileExistsError(f"Silver output already exists: {output_path}")

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = output_path.with_suffix(".tmp.parquet")

    silver.write_parquet(
        temporary_path,
        compression="zstd",
        statistics=True,
    )

    # Path.replace performs an atomic replacement where the
    # operating system and filesystem support it.
    temporary_path.replace(output_path)


def write_manifest(
    manifest: dict[str, Any],
    manifest_path: Path,
    *,
    replace: bool = False,
) -> None:
    """
    Atomically write the Silver manifest.
    """

    if manifest_path.exists() and not replace:
        raise FileExistsError(f"Silver manifest already exists: {manifest_path}")

    manifest_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = manifest_path.with_suffix(".tmp.json")

    temporary_path.write_text(
        json.dumps(manifest, indent=2),
        encoding="utf-8",
    )

    temporary_path.replace(manifest_path)


def run_silver_pipeline(
    *,
    extract: ExtractSpec,
    replace: bool = False,
) -> dict[str, Any]:
    """
    Build and validate one date-bounded Silver artifact.

    Bronze remains immutable. Silver may be replaced only when
    replace=True is explicitly provided.
    """

    output_path = silver_requests(
        start_date=extract.start_date,
        end_date=extract.end_date,
        dataset_id=extract.dataset_id,
    )

    manifest_path = silver_manifest(
        start_date=extract.start_date,
        end_date=extract.end_date,
        dataset_id=extract.dataset_id,
    )

    if not replace:
        if output_path.exists():
            raise FileExistsError(
                f"Silver output already exists: "
                f"{output_path}\n"
                "Run with replace=True to rebuild it."
            )

        if manifest_path.exists():
            raise FileExistsError(
                f"Silver manifest already exists: "
                f"{manifest_path}\n"
                "Run with replace=True to rebuild it."
            )

    print("Loading and validating Bronze...")

    bronze, source_manifest = load_bronze_extract(
        extract=extract,
    )

    print("Transforming Bronze to Silver...")

    silver = transform_requests(bronze)

    print("Validating Silver...")

    quality_metrics = validate_requests(
        silver,
        expected_rows=bronze.height,
        start_at=extract.start_at,
        end_at=extract.end_at,
    )

    manifest: dict[str, Any] = {
        "dataset_id": extract.dataset_id,
        "grain": ("one row per NYC 311 service request"),
        "start_date_inclusive": (extract.start_date.isoformat()),
        "end_date_exclusive": (extract.end_date.isoformat()),
        "source_page_count": (source_manifest["page_count"]),
        "source_record_count": bronze.height,
        "silver_record_count": silver.height,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "output_file": output_path.name,
        "schema": {column: str(dtype) for column, dtype in silver.schema.items()},
        "quality_metrics": quality_metrics,
    }

    print(f"Writing Silver to {output_path}...")

    write_silver(
        silver=silver,
        output_path=output_path,
        replace=replace,
    )

    print("Verifying persisted Silver artifact...")

    persisted_silver = pl.read_parquet(output_path)

    if persisted_silver.height != silver.height:
        raise RuntimeError(
            "Persisted Silver row count does not match the in-memory table"
        )

    if persisted_silver.schema != silver.schema:
        raise RuntimeError("Persisted Silver schema does not match the in-memory table")

    # Publish the manifest last. Its presence signals that the
    # complete artifact was written and successfully read back.
    write_manifest(
        manifest=manifest,
        manifest_path=manifest_path,
        replace=replace,
    )

    print("Silver pipeline complete")
    print(f"Rows: {silver.height:,}")
    print(f"Parquet: {output_path}")
    print(f"Manifest: {manifest_path}")

    return manifest
