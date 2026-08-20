import json
from datetime import date, datetime, timezone
from typing import Any

import polars as pl

from city_pulse.bronze import (
    load_bronze_extract,
    load_bronze_pages,
    validate_bronze_artifact,
)
from city_pulse.paths import (
    DEFAULT_NYC311_DATASET_ID,
    bronze_manifest_path,
    bronze_pages,
    silver_manifest,
    silver_requests,
)
from city_pulse.settings import NYC311_Q1_2025
from city_pulse.silver import (
    transform_requests,
    validate_requests,
    write_manifest,
    write_silver,
)

EXTRACT = NYC311_Q1_2025


def build_silver() -> None:
    output_path = silver_requests(
        start_date=EXTRACT.start_date,
        end_date=EXTRACT.end_date,
    )

    manifest_path = silver_manifest(
        start_date=EXTRACT.start_date,
        end_date=EXTRACT.end_date,
    )

    # Fail before loading and parsing all Bronze pages.
    if output_path.exists():
        raise FileExistsError(f"Silver output already exists: {output_path}")

    if manifest_path.exists():
        raise FileExistsError(f"Silver manifest already exists: {manifest_path}")

    bronze, source_manifest = load_bronze_extract(EXTRACT)

    print("Transforming Bronze to Silver...")
    silver = transform_requests(bronze)

    print("Validating Silver table...")
    quality_metrics = validate_requests(
        silver,
        expected_rows=bronze.height,
        start_at=EXTRACT.start_at,
        end_at=EXTRACT.end_at,
    )

    manifest = {
        "dataset_id": DEFAULT_NYC311_DATASET_ID,
        "grain": "one row per NYC 311 service request",
        "start_date_inclusive": EXTRACT.start_date.isoformat(),
        "end_date_exclusive": EXTRACT.end_date.isoformat(),
        "source_page_count": source_manifest["page_count"],
        "source_record_count": bronze.height,
        "silver_record_count": silver.height,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
        "output_file": output_path.name,
        "schema": {column: str(dtype) for column, dtype in silver.schema.items()},
        "quality_metrics": quality_metrics,
    }

    print(f"Writing {output_path}...")
    write_silver(
        silver=silver,
        output_path=output_path,
    )

    # Verify the persisted artifact before publishing its manifest.
    persisted_silver = pl.read_parquet(output_path)

    if persisted_silver.height != silver.height:
        raise RuntimeError(
            "Persisted Silver row count does not match the in-memory table"
        )

    if persisted_silver.schema != silver.schema:
        raise RuntimeError("Persisted Silver schema does not match the in-memory table")

    # The manifest is written last so its presence indicates a completed build.
    write_manifest(
        manifest=manifest,
        manifest_path=manifest_path,
    )

    print("Silver build complete")
    print(f"Rows: {silver.height:,}")
    print(f"Parquet: {output_path}")
    print(f"Manifest: {manifest_path}")


if __name__ == "__main__":
    build_silver()
