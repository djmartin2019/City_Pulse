# City Pulse

City Pulse is a Python data-analysis and data-engineering practice project built around the [NYC 311 Service Requests dataset](https://data.cityofnewyork.us/resource/erm2-nwe9.json).

The project currently extracts a fixed date range from the NYC Open Data API, preserves the raw responses as an immutable Bronze artifact, and transforms those records into a typed, analysis-ready Silver Parquet table.

The immediate analytical mission is to assess Q1 2025 NYC 311 demand and resolution outcomes: identify the complaint workflows that combine substantial request volume with potentially poor resolution outcomes and determine which areas deserve deeper operational investigation.

## Current scope

The active extraction is defined once in `src/city_pulse/settings.py`:

```python
NYC311_Q1_2025 = ExtractSpec(
    dataset_id="erm2-nwe9",
    start_date=date(2025, 1, 1),
    end_date=date(2025, 4, 1),
)
```

The date interval follows an inclusive/exclusive convention:

```text
2025-01-01 <= created_date < 2025-04-01
```

The current Bronze extraction contains 884,765 service requests across 18 JSON pages. One row represents one NYC 311 service request, identified by `unique_key`.

To process a different period, change the `ExtractSpec` in `settings.py`. Both the Bronze and Silver pipelines consume the same specification, so the dataset ID and dates are not repeated across commands.

## Pipeline architecture

```text
NYC Open Data API
        |
        v
Bronze pipeline
  - requests date-bounded pages
  - preserves raw API responses
  - records checksums and extraction metadata
  - publishes only completed extracts
        |
        v
Silver pipeline
  - loads and validates Bronze
  - selects and types analytical fields
  - standardizes selected categories
  - creates temporal and lifecycle fields
  - validates grain and date boundaries
  - writes and verifies Parquet
        |
        v
Analysis notebooks
  - demand concentration
  - temporal and geographic patterns
  - closure and resolution outcomes
```

Responsibilities are separated by module:

| File | Responsibility |
|---|---|
| `src/city_pulse/main.py` | Typer CLI and pipeline selection |
| `src/city_pulse/settings.py` | Shared dataset and extraction-window configuration |
| `src/city_pulse/paths.py` | Bronze and Silver artifact locations |
| `src/city_pulse/bronze.py` | Bronze extraction, loading, and artifact validation |
| `src/city_pulse/silver.py` | Silver transformation, validation, and artifact publishing |
| `notebooks/` | Exploration and mission-driven analysis |

The `city-pulse` CLI is the canonical way to execute pipelines. Older code under `pipeline/` or `scripts/` is legacy scaffolding and should not be treated as a second implementation.

## Requirements and setup

- Python 3.14 or newer
- [`uv`](https://docs.astral.sh/uv/)
- Internet access for Bronze extraction

Install the project and its dependencies:

```bash
uv sync
```

Display the available commands:

```bash
uv run city-pulse --help
```

The command uses a hyphen:

```text
city-pulse    CLI command
city_pulse    Python package
```

## Commands

### Extract Bronze

```bash
uv run city-pulse extract-bronze
```

The Bronze pipeline:

1. Reads the configured `ExtractSpec`.
2. Calls the NYC Open Data JSON endpoint in ordered pages of 50,000 records.
3. Filters on the configured inclusive start and exclusive end dates.
4. Orders records by `created_date` and `unique_key`.
5. Writes each raw response as `page_00001.json`, `page_00002.json`, and so on.
6. Records page counts, record counts, query details, sizes, URLs, and SHA-256 checksums in `manifest.json`.
7. Writes into a `.partial` directory and assigns the final directory name only after the complete extraction succeeds.

Bronze is immutable. If an extract already exists for the configured dataset and date range, the command raises `FileExistsError` rather than overwriting it.

An incomplete extraction remains in a directory ending with `.partial`. Inspect the failure before deciding whether to remove the partial artifact and retry.

No Socrata application token is required. The pipeline uses the public NYC Open Data endpoint. The extractor supports an optional token internally, but the current CLI does not require or send one.

### Build Silver

```bash
uv run city-pulse build-silver
```

The Silver pipeline:

1. Locates the Bronze pages and manifest for the configured extraction.
2. Requires the Bronze manifest status to be `complete`.
3. Reconciles physical page count and loaded record count with the Bronze manifest.
4. Transforms the request-grain Bronze DataFrame into the Silver schema.
5. Validates row count, `unique_key`, creation timestamps, and extraction boundaries.
6. Records nonfatal quality conditions such as negative resolution durations, lifecycle disagreements, and unknown boroughs.
7. Writes `requests.parquet` with Zstandard compression.
8. Reads the Parquet file back and verifies its row count and schema.
9. Writes the Silver manifest last, signaling a completed build.

Silver is derived from Bronze and may be rebuilt explicitly:

```bash
uv run city-pulse build-silver --replace
```

Without `--replace`, the command refuses to overwrite an existing Silver Parquet file or manifest.

### Run both pipelines

```bash
uv run city-pulse run-all
```

This runs Bronze extraction followed by the Silver build. It is intended for a new extraction window. Because Bronze is immutable, `run-all` will stop if the configured Bronze artifact already exists.

For the existing Q1 2025 Bronze data, run only:

```bash
uv run city-pulse build-silver
```

or, to rebuild an existing Silver artifact:

```bash
uv run city-pulse build-silver --replace
```

## Data layout

Artifacts are organized by layer, dataset, and date range:

```text
data/
├── bronze/
│   └── nyc311/
│       └── erm2-nwe9/
│           └── 2025-01-01_2025-04-01/
│               ├── page_00001.json
│               ├── ...
│               ├── page_00018.json
│               └── manifest.json
└── silver/
    └── nyc311/
        └── erm2-nwe9/
            └── 2025-01-01_2025-04-01/
                ├── requests.parquet
                └── manifest.json
```

The `CITY_PULSE_DATA_DIR` environment variable can override the root `data/` directory. Without it, artifacts are stored under the repository's `data/` directory.

Generated data is excluded from Git through `.gitignore`.

## Bronze contract

Bronze preserves the API response without analytical transformation. Its manifest documents:

- Dataset ID and source URLs
- Inclusive start and exclusive end dates
- SoQL filter and deterministic ordering
- Page size, page count, and total record count
- Extraction start and completion timestamps in UTC
- Page filenames, sizes, offsets, and record counts
- SHA-256 checksum for every raw page
- Completion status

The final Bronze directory represents a completed immutable source artifact. A `.partial` directory represents an interrupted or incomplete attempt.

## Silver contract

Silver retains the same grain as Bronze: one row per service request.

The transformation currently creates fields in these analytical groups:

- Identity: `unique_key`
- Time: parsed creation, closure, due, and resolution-update timestamps
- Classification: agency, complaint type, descriptor, and location type
- Lifecycle: standardized status, closure evidence, and resolution duration
- Geography: raw and cleaned borough, ZIP code, city, community board, and coordinates
- Intake: standardized request channel
- Derived time features: date, hour, weekday, and month

Raw and cleaned variants are retained where the distinction matters. For example:

```text
borough_raw           Original source value
borough_standardized  Consistent capitalization
borough_clean         Semantic missing labels represented as null
has_known_borough     Boolean analytical flag
```

The current closure definition is:

> A request is closed when it has a non-null closure timestamp that is not earlier than its creation timestamp.

The source status is retained separately so disagreements can be measured rather than hidden.

## Validation philosophy

Conditions that invalidate the artifact stop the build:

- Bronze manifest is not complete
- Page count or loaded record count disagrees with the Bronze manifest
- Silver row count changes unexpectedly
- `unique_key` is null or not unique
- `created_at` cannot be parsed
- A request falls outside the configured extraction window
- Persisted Parquet row count or schema differs from the in-memory result

Conditions that may be legitimate source-data issues are recorded in the Silver manifest:

- Negative resolution duration
- Status and closure-timestamp disagreement
- Unknown or unspecified borough

This distinction allows the pipeline to reject structurally untrustworthy artifacts while preserving measurable source anomalies for analysis.

## Reading Silver in a notebook

```python
import polars as pl

from city_pulse.paths import silver_requests
from city_pulse.settings import NYC311_Q1_2025


extract = NYC311_Q1_2025

silver_path = silver_requests(
    start_date=extract.start_date,
    end_date=extract.end_date,
    dataset_id=extract.dataset_id,
)

silver = pl.scan_parquet(silver_path)
```

`scan_parquet()` is lazy: Polars can defer work and read only the columns and rows required by an analysis. Call `.collect()` when a result is needed.

Example complaint summary:

```python
complaint_summary = (
    silver
    .group_by("complaint_type")
    .agg(
        pl.len().alias("request_count"),
        pl.col("is_closed")
        .mean()
        .alias("closure_rate"),
        pl.col("resolution_hours")
        .median()
        .alias("median_resolution_hours"),
    )
    .sort("request_count", descending=True)
    .collect()
)
```

## Current limitations

- Extraction uses offset pagination. This is acceptable for the fixed historical range but is not yet a production incremental-ingestion strategy.
- API requests do not currently retry transient failures.
- Bronze JSON pages are loaded into memory before transformation.
- The CLI operates on the single `ExtractSpec` selected in `settings.py`; it does not yet accept runtime date options.
- Bronze is immutable, but automatic recovery or resumption from `.partial` extracts is not implemented.
- Silver replacement is explicit but does not retain historical Silver versions.
- Automated tests have not yet been established.
- Gold analytical marts, an API, and a dashboard are outside the current working scope.

## Next analytical milestone

Use the validated Silver table to answer:

> Which complaint types account for 80% of Q1 2025 demand, and which high-volume workflows combine that demand with relatively poor resolution outcomes?

The initial deliverable should be a defensible notebook and short analytical memo rather than a dashboard.
