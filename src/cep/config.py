"""Constants, time helpers and dataset descriptions.

Time rules used everywhere in the project
-----------------------------------------
* Every timestamp is stored and compared in UTC.
* Daily indicators and building schedules are shown in local campus time,
  Asia/Riyadh (UTC+03:00). Riyadh has no daylight-saving time, so a local
  day always has exactly 96 fifteen-minute intervals.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

INTERVAL_MINUTES = 15
INTERVAL = timedelta(minutes=INTERVAL_MINUTES)
INTERVALS_PER_DAY = 24 * 60 // INTERVAL_MINUTES  # 96
LOCAL_TZ_NAME = "Asia/Riyadh"
LOCAL_TZ = timezone(timedelta(hours=3), LOCAL_TZ_NAME)
UTC = timezone.utc

# A reading is "late" when it reaches the pipeline more than this long after
# its interval ended. Normal delivery uses 3-hour micro-batches (at most
# 3 h 05 min after the interval ends), so 4 hours separates late from normal.
LATE_AFTER = timedelta(hours=4)
# Feature settings.
FEATURE_WINDOW_INTERVALS = 4
LAST_KNOWN_LOOKBACK = timedelta(hours=24)

WEEKDAYS = ("Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday")


# ---------------------------------------------------------------- time helpers
def parse_utc(text: str) -> datetime:
    """Parse an ISO-8601 timestamp that carries a zone ('Z' or an offset)."""
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError("timestamp has no time zone: " + text)
    return value.astimezone(UTC)


def iso_z(value: datetime) -> str:
    """UTC timestamp as '2026-06-07T07:00:00Z'."""
    return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def spark_ts(value: datetime) -> str:
    """UTC timestamp as 'yyyy-MM-dd HH:mm:ss' (Spark session time zone is UTC)."""
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")


def local_date(value: datetime) -> date:
    return value.astimezone(LOCAL_TZ).date()


def floor_interval(value: datetime) -> datetime:
    value = value.astimezone(UTC)
    minute = value.minute - value.minute % INTERVAL_MINUTES
    return value.replace(minute=minute, second=0, microsecond=0)


def local_day_bounds(day: date) -> tuple[datetime, datetime]:
    """UTC start (inclusive) and end (exclusive) of a local campus day."""
    start = datetime(day.year, day.month, day.day, tzinfo=LOCAL_TZ).astimezone(UTC)
    return start, start + timedelta(days=1)


# -------------------------------------------------------------- dataset files
@dataclass(frozen=True)
class BatchEntry:
    batch_id: str
    file: str               # path relative to the dataset folder
    available_at: datetime  # when the batch reached the pipeline (simulated clock)
    kind: str = "regular"
    note: str = ""


@dataclass(frozen=True)
class Dataset:
    name: str
    folder: Path
    period_start_local: date
    days: int
    prediction_times: tuple[datetime, ...]
    description: str = ""

    @property
    def registry_path(self) -> Path:
        return self.folder / "meter_registry.csv"

    @property
    def schedule_path(self) -> Path:
        return self.folder / "building_schedule.csv"

    @property
    def manifest_path(self) -> Path:
        return self.folder / "batch_manifest.json"

    @property
    def local_dates(self) -> list[date]:
        return [self.period_start_local + timedelta(days=i) for i in range(self.days)]

    def batches(self) -> list[BatchEntry]:
        rows = json.loads(self.manifest_path.read_text(encoding="utf-8"))
        entries = [BatchEntry(r["batch_id"], r["file"], parse_utc(r["available_at"]),
                              r.get("kind", "regular"), r.get("note", "")) for r in rows]
        return sorted(entries, key=lambda e: (e.available_at, e.batch_id))

    def batch(self, batch_id: str) -> BatchEntry:
        for entry in self.batches():
            if entry.batch_id == batch_id:
                return entry
        raise KeyError(batch_id)

    @classmethod
    def load(cls, folder: str | Path) -> "Dataset":
        folder = Path(folder)
        meta = json.loads((folder / "dataset.json").read_text(encoding="utf-8"))
        return cls(name=meta["name"], folder=folder,
                   period_start_local=date.fromisoformat(meta["period_start_local"]),
                   days=int(meta["days"]),
                   prediction_times=tuple(parse_utc(t) for t in meta["prediction_times"]),
                   description=meta.get("description", ""))
