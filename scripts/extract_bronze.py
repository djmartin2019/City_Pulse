import os
from datetime import date

from city_pulse.bronze import extract_requests
from city_pulse.paths import (
    DEFAULT_NYC311_DATASET_ID,
    bronze_extract_dir,
)
from city_pulse.settings import NYC311_Q1_2025

EXTRACT = NYC311_Q1_2025


def extract_bronze() -> None:
    output_dir = bronze_extract_dir(
        start_date=EXTRACT.start_date,
        end_date=EXTRACT.end_date,
    )

    manifest = extract_requests(
        start_date=EXTRACT.start_date,
        end_date=EXTRACT.end_date,
        output_dir=output_dir,
        dataset_id=DEFAULT_NYC311_DATASET_ID,
        app_token=os.getenv("SOCRATA_APP_TOKEN"),
    )

    print("Bronze extraction complete")
    print(f"Records: {manifest['record_count']:,}")
    print(f"Pages: {manifest['page_count']:,}")
    print(f"Directory: {output_dir}")


if __name__ == "__main__":
    extract_bronze()
