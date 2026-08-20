from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from typing import Literal

from city_pulse.settings import (
    DEFAULT_NYC311_DATASET_ID,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = (
    Path(
        os.environ.get(
            "CITY_PULSE_DATA_DIR",
            PROJECT_ROOT / "data",
        )
    )
    .expanduser()
    .resolve()
)

BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"
QUARANTINE_DIR = DATA_DIR / "quarantine"

BronzeFileKind = Literal["data", "metadata"]

BRONZE_FILENAMES: dict[BronzeFileKind, str] = {
    "data": "snapshot.json",
    "metadata": "snapshot.metadata.json",
}


def date_range_name(
    start_date: date,
    end_date: date,
) -> str:
    if end_date <= start_date:
        raise ValueError("end_date must be later than start_date")

    return f"{start_date.isoformat()}_{end_date.isoformat()}"


def bronze_nyc311_dir(
    dataset_id: str = DEFAULT_NYC311_DATASET_ID,
) -> Path:
    return BRONZE_DIR / "nyc311" / dataset_id


def bronze_extract_dir(
    start_date: date,
    end_date: date,
    dataset_id: str = DEFAULT_NYC311_DATASET_ID,
) -> Path:
    return BRONZE_DIR / "nyc311" / dataset_id / date_range_name(start_date, end_date)


def bronze_manifest_path(
    start_date: date,
    end_date: date,
    dataset_id: str = DEFAULT_NYC311_DATASET_ID,
) -> Path:
    return (
        bronze_extract_dir(
            start_date,
            end_date,
            dataset_id,
        )
        / "manifest.json"
    )


def bronze_pages(
    start_date: date,
    end_date: date,
    dataset_id: str = DEFAULT_NYC311_DATASET_ID,
) -> tuple[Path, ...]:
    extract_dir = bronze_extract_dir(
        start_date,
        end_date,
        dataset_id,
    )

    if not extract_dir.is_dir():
        raise FileNotFoundError(f"Bronze extract does not exist: {extract_dir}")

    pages = tuple(sorted(extract_dir.glob("page_*.json")))

    if not pages:
        raise FileNotFoundError(f"No Bronze pages found in: {extract_dir}")

    return pages


def bronze_snapshot(
    dataset_id: str = "erm2-nwe9",
    kind: BronzeFileKind = "data",
) -> Path:
    """Return the Bronze snapshot path for NYC 311 dataset."""
    return BRONZE_DIR / "nyc311" / dataset_id / BRONZE_FILENAMES[kind]


def require_file(path: Path) -> Path:
    """Return a path or raise a descriptive error if it is missing."""
    if not path.is_file():
        raise FileNotFoundError(f"Required data file does not exist: {path}")

    return path


def silver_extract_dir(
    start_date: date,
    end_date: date,
    dataset_id: str = DEFAULT_NYC311_DATASET_ID,
) -> Path:
    return SILVER_DIR / "nyc311" / dataset_id / date_range_name(start_date, end_date)


def silver_requests(
    start_date: date,
    end_date: date,
    dataset_id: str = DEFAULT_NYC311_DATASET_ID,
) -> Path:
    """Return the Silver request-table path."""

    return (
        silver_extract_dir(
            start_date=start_date,
            end_date=end_date,
            dataset_id=dataset_id,
        )
        / "requests.parquet"
    )


def silver_manifest(
    start_date: date,
    end_date: date,
    dataset_id: str = DEFAULT_NYC311_DATASET_ID,
) -> Path:
    """Return the Silver manifest path."""

    return (
        silver_extract_dir(
            start_date=start_date,
            end_date=end_date,
            dataset_id=dataset_id,
        )
        / "manifest.json"
    )
