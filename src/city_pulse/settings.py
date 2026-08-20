from dataclasses import dataclass
from datetime import date, datetime, time

DEFAULT_NYC311_DATASET_ID = "erm2-nwe9"


@dataclass(frozen=True)
class ExtractSpec:
    dataset_id: str
    start_date: date
    end_date: date
    page_size: int = 50_000

    def __post_init__(self) -> None:
        if self.end_date <= self.start_date:
            raise ValueError("end_date must be later than start_date")

        if self.page_size <= 0:
            raise ValueError("page_size must be greater than zero")

    @property
    def start_at(self) -> datetime:
        return datetime.combine(self.start_date, time.min)

    @property
    def end_at(self) -> datetime:
        return datetime.combine(
            self.end_date,
            time.min,
        )


NYC311_Q1_2025 = ExtractSpec(
    dataset_id=DEFAULT_NYC311_DATASET_ID,
    start_date=date(2025, 1, 1),
    end_date=date(2025, 4, 1),
)
