from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import polars as pl

from city_pulse.paths import (
    bronze_extract_dir,
    bronze_manifest_path,
    bronze_pages,
)
from city_pulse.settings import ExtractSpec

DEFAULT_PAGE_SIZE = 50_000


def dataset_api_url(dataset_id: str) -> str:
    return f"https://data.cityofnewyork.us/resource/{dataset_id}.json"


def write_json_atomic(
    content: dict[str, Any],
    output_path: Path,
) -> None:
    temporary_path = output_path.with_suffix(".tmp.json")

    temporary_path.write_text(
        json.dumps(content, indent=2),
        encoding="utf-8",
    )

    temporary_path.replace(output_path)


def extract_requests(
    *,
    start_date: date,
    end_date: date,
    output_dir: Path,
    dataset_id: str,
    page_size: int = DEFAULT_PAGE_SIZE,
    app_token: str | None = None,
) -> dict[str, Any]:
    """
    Extract raw NYC 311 service requests into immutable
    date-bounded Bronze pages.
    """

    if end_date <= start_date:
        raise ValueError("end_date must be later than start_date")

    if page_size <= 0:
        raise ValueError("page_size must be greater than zero")

    if output_dir.exists():
        raise FileExistsError(f"Bronze extract already exists: {output_dir}")

    partial_dir = output_dir.with_name(f"{output_dir.name}.partial")

    if partial_dir.exists():
        raise FileExistsError(f"An incomplete extraction already exists: {partial_dir}")

    partial_dir.mkdir(parents=True)

    where_clause = (
        f"created_date >= "
        f"'{start_date.isoformat()}T00:00:00' "
        f"AND created_date < "
        f"'{end_date.isoformat()}T00:00:00'"
    )

    order_clause = "created_date ASC, unique_key ASC"

    headers = {
        "User-Agent": ("city-pulse-data-project/0.1"),
    }

    if app_token:
        headers["X-App-Token"] = app_token

    started_at = datetime.now(timezone.utc)
    page_metadata: list[dict[str, Any]] = []

    total_records = 0
    offset = 0
    page_number = 1

    with httpx.Client(
        timeout=120,
        follow_redirects=True,
        headers=headers,
    ) as client:
        while True:
            params = {
                "$limit": page_size,
                "$offset": offset,
                "$order": order_clause,
                "$where": where_clause,
            }

            print(f"Downloading page {page_number:,}; offset {offset:,}")

            response = client.get(
                dataset_api_url(dataset_id),
                params=params,
            )
            response.raise_for_status()

            records = response.json()

            if not isinstance(records, list):
                raise TypeError("Expected the API response to be a JSON array")

            record_count = len(records)

            if record_count == 0:
                break

            raw_data = response.content

            page_path = partial_dir / f"page_{page_number:05d}.json"
            temporary_page_path = page_path.with_suffix(".tmp.json")

            temporary_page_path.write_bytes(raw_data)
            temporary_page_path.replace(page_path)

            checksum = hashlib.sha256(raw_data).hexdigest()

            page_metadata.append(
                {
                    "page_number": page_number,
                    "offset": offset,
                    "record_count": record_count,
                    "size_bytes": len(raw_data),
                    "sha256": checksum,
                    "filename": page_path.name,
                    "source_url": str(response.url),
                }
            )

            total_records += record_count

            print(f"Saved {record_count:,} records to {page_path.name}")

            if record_count < page_size:
                break

            offset += page_size
            page_number += 1

    manifest = {
        "dataset_id": dataset_id,
        "start_date_inclusive": (start_date.isoformat()),
        "end_date_exclusive": (end_date.isoformat()),
        "where_clause": where_clause,
        "order": order_clause,
        "page_size": page_size,
        "page_count": len(page_metadata),
        "record_count": total_records,
        "extraction_started_at_utc": (started_at.isoformat()),
        "extraction_completed_at_utc": (datetime.now(timezone.utc).isoformat()),
        "status": "complete",
        "pages": page_metadata,
    }

    write_json_atomic(
        manifest,
        partial_dir / "manifest.json",
    )

    # Only a complete artifact receives the final directory name.
    partial_dir.replace(output_dir)

    return manifest


def load_bronze_pages(
    page_paths: Sequence[Path],
) -> pl.DataFrame:
    if not page_paths:
        raise ValueError("At least one Bronze page is required")

    return pl.concat(
        [
            pl.read_json(
                page_path,
                infer_schema_length=None,
            )
            for page_path in page_paths
        ],
        how="diagonal_relaxed",
        rechunk=True,
    )


def validate_bronze_artifact(
    *,
    bronze: pl.DataFrame,
    page_paths: Sequence[Path],
    manifest: dict[str, Any],
) -> None:
    if manifest.get("status") != "complete":
        raise ValueError("Bronze manifest is not marked complete")

    expected_pages = manifest["page_count"]

    if len(page_paths) != expected_pages:
        raise ValueError(
            f"Expected {expected_pages:,} pages, found {len(page_paths):,}"
        )

    expected_rows = manifest["record_count"]

    if bronze.height != expected_rows:
        raise ValueError(f"Expected {expected_rows:,} rows, loaded {bronze.height:,}")


def load_bronze_extract(
    extract: ExtractSpec,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """
    Locate, load, and validate one complete bronze extraction.
    """

    page_paths = bronze_pages(
        start_date=extract.start_date,
        end_date=extract.end_date,
        dataset_id=extract.dataset_id,
    )

    manifest_path = bronze_manifest_path(
        start_date=extract.start_date,
        end_date=extract.end_date,
        dataset_id=extract.dataset_id,
    )

    manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))

    bronze = load_bronze_pages(page_paths)

    validate_bronze_artifact(
        bronze=bronze,
        page_paths=page_paths,
        manifest=manifest,
    )

    return bronze, manifest


def run_bronze_pipeline(
    *,
    extract: ExtractSpec,
) -> dict[str, Any]:
    output_dir = bronze_extract_dir(
        start_date=extract.start_date,
        end_date=extract.end_date,
        dataset_id=extract.dataset_id,
    )

    return extract_requests(
        start_date=extract.start_date,
        end_date=extract.end_date,
        output_dir=output_dir,
        dataset_id=extract.dataset_id,
        page_size=extract.page_size,
    )
