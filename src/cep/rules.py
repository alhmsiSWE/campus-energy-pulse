"""Transformation rules — the single source of truth.

Both implementations use these functions:
* ``reference.py`` (pure Python, used by the unit tests), and
* ``spark_pipeline.py`` (PySpark + Delta Lake, the real pipeline).

So a rule is written once, tested once in ``tests/``, and executed by Spark.

Counting unit
-------------
A *message* (one JSONL line) is not a *reading*. A reading is identified by its
business key ``meter_id + interval_start``; a key can have several revisions.
Every message in a batch gets exactly one outcome, so
``events_received == sum(all outcomes)``.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path

from .config import (FEATURE_WINDOW_INTERVALS, INTERVAL, INTERVAL_MINUTES, INTERVALS_PER_DAY,
                     LAST_KNOWN_LOOKBACK, LATE_AFTER, LOCAL_TZ, UTC, WEEKDAYS, floor_interval,
                     local_date, parse_utc)

KWH_Q = Decimal("0.001")
PCT_Q = Decimal("0.01")
REQUIRED_FIELDS = ("event_id", "meter_id", "interval_start", "received_at", "kwh", "revision")

# Outcomes (one per message)
NEW_READING = "NEW_READING"              # first accepted revision of a key
CORRECTED_READING = "CORRECTED_READING"  # higher revision replaced the current value
STALE_REVISION = "STALE_REVISION"        # valid but lower revision: kept in history only
DUPLICATE_EVENT = "DUPLICATE_EVENT"      # same event_id redelivered: dropped (trace kept in Bronze)
DUPLICATE_READING = "DUPLICATE_READING"  # new event_id, same key + revision + value: no-op
CONFLICT = "CONFLICT"                    # same key + revision, different value: logged, not applied
QUARANTINED = "QUARANTINED"              # failed a validation rule
OUTCOMES = (NEW_READING, CORRECTED_READING, STALE_REVISION, DUPLICATE_EVENT,
            DUPLICATE_READING, CONFLICT, QUARANTINED)


# ------------------------------------------------------------ reference data
@dataclass(frozen=True)
class Meter:
    meter_id: str
    building_id: str
    building_name: str
    building_type: str
    high_kwh_threshold: Decimal


@dataclass(frozen=True)
class ScheduleDay:
    building_id: str
    weekday: str
    open_local: str | None   # "HH:MM"; None on a closed day
    close_local: str | None

    @property
    def is_closed(self) -> bool:
        return self.open_local is None


def _hhmm(text: str) -> str:
    hours, minutes = text.split(":")
    if not (0 <= int(hours) <= 23 and 0 <= int(minutes) <= 59 and len(minutes) == 2):
        raise ValueError("time must be HH:MM between 00:00 and 23:59: " + text)
    return f"{int(hours):02d}:{minutes}"


def load_registry(path: Path) -> dict[str, Meter]:
    meters: dict[str, Meter] = {}
    with Path(path).open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            meter_id = row["meter_id"].strip()
            if not meter_id or meter_id in meters:
                raise ValueError("meter_id must be present and unique: " + repr(meter_id))
            threshold = Decimal(row["high_kwh_threshold"].strip())
            if threshold <= 0:
                raise ValueError("threshold must be positive for " + meter_id)
            meters[meter_id] = Meter(meter_id, row["building_id"].strip(), row["building_name"].strip(),
                                     row["building_type"].strip(), threshold.quantize(KWH_Q))
    if len({m.building_id for m in meters.values()}) != len(meters):
        raise ValueError("this project expects exactly one meter per building")
    return meters


def load_schedule(path: Path, building_ids: set[str]) -> dict[tuple[str, str], ScheduleDay]:
    """Closed day = a row whose open_local and close_local are both empty."""
    days: dict[tuple[str, str], ScheduleDay] = {}
    with Path(path).open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            building, weekday = row["building_id"].strip(), row["weekday"].strip()
            if weekday not in WEEKDAYS:
                raise ValueError("unknown weekday: " + weekday)
            opening, closing = row["open_local"].strip(), row["close_local"].strip()
            if bool(opening) != bool(closing):
                raise ValueError(f"{building} {weekday}: give both times or leave both empty")
            if opening:
                opening, closing = _hhmm(opening), _hhmm(closing)
                if not opening < closing:
                    raise ValueError(f"{building} {weekday}: open must be before close")
            day = ScheduleDay(building, weekday, opening or None, closing or None)
            if (building, weekday) in days:
                raise ValueError(f"duplicate schedule row {building} {weekday}")
            days[(building, weekday)] = day
    for building in building_ids:
        missing = [w for w in WEEKDAYS if (building, w) not in days]
        if missing:
            raise ValueError(f"{building} has no schedule row for {missing}")
    return days


def is_operating(schedule: dict[tuple[str, str], ScheduleDay], building_id: str, at: datetime) -> bool:
    local = at.astimezone(LOCAL_TZ)
    day = schedule[(building_id, WEEKDAYS[local.weekday()])]
    if day.is_closed:
        return False
    return day.open_local <= local.strftime("%H:%M") < day.close_local


# ------------------------------------------------------------- event parsing
@dataclass(frozen=True)
class Event:
    event_id: str
    meter_id: str
    interval_start: datetime
    received_at: datetime
    kwh: Decimal
    revision: int

    @property
    def key(self) -> tuple[str, datetime]:
        return (self.meter_id, self.interval_start)


@dataclass(frozen=True)
class Validation:
    event: Event | None
    reason: str | None
    fields: dict            # parsed JSON object, or {} when the line is not an object


def payload_sha256(raw_line: str) -> str:
    """Hash of the message content (key order and spacing do not matter)."""
    try:
        canonical = json.dumps(json.loads(raw_line), sort_keys=True, separators=(",", ":"))
    except (ValueError, TypeError):
        canonical = raw_line.strip()
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def raw_value(value) -> str | None:
    if value is None:
        return None
    return value if isinstance(value, str) else json.dumps(value)


def parse_kwh(value) -> tuple[Decimal | None, str | None]:
    """kWh must be a JSON number (not a string), finite and not negative."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None, "BAD_KWH_NOT_A_NUMBER"
    if isinstance(value, float) and not math.isfinite(value):
        return None, "BAD_KWH_NOT_FINITE"
    try:
        kwh = Decimal(str(value))
    except InvalidOperation:
        return None, "BAD_KWH_NOT_A_NUMBER"
    if kwh < 0:
        return None, "NEGATIVE_KWH"
    return kwh.quantize(KWH_Q, rounding=ROUND_HALF_UP), None


def validate_line(raw_line: str, known_meters: set[str]) -> Validation:
    """Return the parsed event, or the first rule it breaks."""
    try:
        fields = json.loads(raw_line)
    except ValueError:
        return Validation(None, "MALFORMED_JSON", {})
    if not isinstance(fields, dict):
        return Validation(None, "MALFORMED_JSON", {})
    for name in REQUIRED_FIELDS:
        value = fields.get(name)
        if value is None or (isinstance(value, str) and not value.strip()):
            return Validation(None, "MISSING_FIELD:" + name, fields)
    if not isinstance(fields["event_id"], str) or not isinstance(fields["meter_id"], str):
        return Validation(None, "BAD_IDENTIFIER", fields)
    try:
        interval_start = parse_utc(str(fields["interval_start"]))
    except ValueError:
        return Validation(None, "BAD_TIMESTAMP:interval_start", fields)
    try:
        received_at = parse_utc(str(fields["received_at"]))
    except ValueError:
        return Validation(None, "BAD_TIMESTAMP:received_at", fields)
    if interval_start.minute % INTERVAL_MINUTES or interval_start.second or interval_start.microsecond:
        return Validation(None, "NOT_ALIGNED_15MIN", fields)
    meter_id = fields["meter_id"].strip()
    if meter_id not in known_meters:
        return Validation(None, "UNKNOWN_METER", fields)
    kwh, reason = parse_kwh(fields["kwh"])
    if reason:
        return Validation(None, reason, fields)
    revision = fields["revision"]
    if isinstance(revision, bool) or not isinstance(revision, int) or revision < 1:
        return Validation(None, "BAD_REVISION", fields)
    if received_at < interval_start + INTERVAL:
        return Validation(None, "RECEIVED_BEFORE_INTERVAL_END", fields)
    event = Event(fields["event_id"].strip(), meter_id, interval_start, received_at, kwh, revision)
    return Validation(event, None, fields)


def event_key_of(fields: dict, raw_line: str) -> str:
    """Identity used for redelivery detection: the event_id, or the content hash."""
    value = fields.get("event_id") if isinstance(fields, dict) else None
    if isinstance(value, str) and value.strip():
        return value.strip()
    return "no-event-id:" + payload_sha256(raw_line)[:16]


# ------------------------------------------------------- stateful Silver rules
@dataclass(frozen=True)
class Revision:
    meter_id: str
    interval_start: datetime
    revision: int
    kwh: Decimal
    event_id: str
    received_at: datetime
    batch_id: str
    available_at: datetime      # first time this revision was available in the pipeline
    is_late: bool

    @property
    def key(self) -> tuple[str, datetime]:
        return (self.meter_id, self.interval_start)


@dataclass
class SilverState:
    """What the pipeline already knows. ``revisions`` holds every accepted revision."""
    ledger: dict[str, str] = field(default_factory=dict)                  # event_key -> payload sha
    revisions: dict[tuple[str, datetime], dict[int, Revision]] = field(default_factory=dict)

    def current(self, key: tuple[str, datetime]) -> Revision | None:
        versions = self.revisions.get(key)
        return versions[max(versions)] if versions else None

    def add(self, revision: Revision) -> None:
        self.revisions.setdefault(revision.key, {})[revision.revision] = revision

    def current_rows(self) -> list[Revision]:
        return [self.current(key) for key in sorted(self.revisions)]

    def all_revisions(self) -> list[Revision]:
        rows = []
        for key in sorted(self.revisions):
            versions = self.revisions[key]
            rows.extend(versions[number] for number in sorted(versions))
        return rows


@dataclass
class BatchResult:
    batch_id: str
    available_at: datetime
    outcomes: list[dict] = field(default_factory=list)
    ledger_rows: list[dict] = field(default_factory=list)
    quarantine_rows: list[dict] = field(default_factory=list)
    conflict_rows: list[dict] = field(default_factory=list)
    new_revisions: list[Revision] = field(default_factory=list)
    changed_keys: set = field(default_factory=set)     # current value changed (new or corrected)
    touched_keys: set = field(default_factory=set)     # every key mentioned by a valid message

    def count(self, outcome: str) -> int:
        return sum(1 for o in self.outcomes if o["outcome"] == outcome)


def classify_batch(lines: list[str], batch_id: str, available_at: datetime,
                   known_meters: set[str], state: SilverState) -> BatchResult:
    """Give every message one outcome, in delivery (line) order. Mutates ``state``.

    ``state`` may be a partial view: it only needs the ledger entries for the
    batch's event keys and all revisions of the batch's business keys.
    """
    result = BatchResult(batch_id, available_at)
    for line_number, raw_line in enumerate(lines, start=1):
        sha = payload_sha256(raw_line)
        check = validate_line(raw_line, known_meters)
        event_key = event_key_of(check.fields, raw_line)
        record = {"line_number": line_number, "event_key": event_key, "outcome": None, "reason": None,
                  "meter_id": None, "interval_start": None, "revision": None}

        # 1. Redelivery of a message that was already processed (same event_id).
        if event_key in state.ledger:
            if state.ledger[event_key] == sha:
                record["outcome"] = DUPLICATE_EVENT
            else:
                record.update(outcome=QUARANTINED, reason="EVENT_ID_REUSED_WITH_DIFFERENT_CONTENT")
                result.quarantine_rows.append(_quarantine_row(event_key, check.fields, record["reason"],
                                                              batch_id, available_at, line_number, raw_line))
            result.outcomes.append(record)
            continue
        state.ledger[event_key] = sha

        # 2. Validation rules.
        if check.event is None:
            record.update(outcome=QUARANTINED, reason=check.reason)
            result.quarantine_rows.append(_quarantine_row(event_key, check.fields, check.reason,
                                                          batch_id, available_at, line_number, raw_line))
            result.ledger_rows.append(_ledger_row(event_key, sha, QUARANTINED, batch_id, available_at, line_number))
            result.outcomes.append(record)
            continue

        event = check.event
        record.update(meter_id=event.meter_id, interval_start=event.interval_start, revision=event.revision)
        result.touched_keys.add(event.key)
        versions = state.revisions.get(event.key, {})

        # 3. Same key and same revision already accepted.
        if event.revision in versions:
            accepted = versions[event.revision]
            if accepted.kwh == event.kwh:
                record["outcome"] = DUPLICATE_READING
            else:
                record["outcome"] = CONFLICT
                result.conflict_rows.append({
                    "meter_id": event.meter_id, "interval_start": event.interval_start,
                    "revision": event.revision, "accepted_kwh": accepted.kwh, "rejected_kwh": event.kwh,
                    "accepted_event_id": accepted.event_id, "rejected_event_id": event.event_id,
                    "batch_id": batch_id, "available_at": available_at})
            result.ledger_rows.append(_ledger_row(event_key, sha, record["outcome"], batch_id, available_at, line_number))
            result.outcomes.append(record)
            continue

        # 4. A new valid revision: always kept in history; current takes the highest.
        previous = state.current(event.key)
        revision = Revision(event.meter_id, event.interval_start, event.revision, event.kwh, event.event_id,
                            event.received_at, batch_id, available_at,
                            is_late=available_at - (event.interval_start + INTERVAL) > LATE_AFTER)
        state.add(revision)
        result.new_revisions.append(revision)
        if previous is None:
            record["outcome"] = NEW_READING
            result.changed_keys.add(event.key)
        elif event.revision > previous.revision:
            record["outcome"] = CORRECTED_READING
            result.changed_keys.add(event.key)
        else:
            record["outcome"] = STALE_REVISION
        record["is_late"] = revision.is_late
        result.ledger_rows.append(_ledger_row(event_key, sha, record["outcome"], batch_id, available_at, line_number))
        result.outcomes.append(record)
    return result


def _ledger_row(event_key, sha, outcome, batch_id, available_at, line_number) -> dict:
    return {"event_key": event_key, "payload_sha256": sha, "outcome": outcome, "batch_id": batch_id,
            "available_at": available_at, "line_number": line_number}


def _quarantine_row(event_key, fields, reason, batch_id, available_at, line_number, raw_line) -> dict:
    return {"event_key": event_key, "meter_id": raw_value(fields.get("meter_id")),
            "interval_start_raw": raw_value(fields.get("interval_start")),
            "kwh_raw": raw_value(fields.get("kwh")), "revision_raw": raw_value(fields.get("revision")),
            "reason": reason, "batch_id": batch_id, "available_at": available_at,
            "line_number": line_number, "raw_json": raw_line}


def batch_report(result: BatchResult, meters: dict[str, Meter], source_file: str) -> dict:
    late = sum(1 for o in result.outcomes
               if o.get("is_late") and o["outcome"] in (NEW_READING, CORRECTED_READING))
    reasons: dict[str, int] = {}
    for row in result.quarantine_rows:
        reasons[row["reason"]] = reasons.get(row["reason"], 0) + 1
    report = {
        "batch_id": result.batch_id,
        "available_at": result.available_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "source_file": source_file,
        "events_received": len(result.outcomes),
        "duplicate_events": result.count(DUPLICATE_EVENT),
        "duplicate_readings": result.count(DUPLICATE_READING),
        "rejected_quarantined": result.count(QUARANTINED),
        "conflicts_logged": result.count(CONFLICT),
        "new_readings": result.count(NEW_READING),
        "corrected_readings": result.count(CORRECTED_READING),
        "stale_revisions_ignored": result.count(STALE_REVISION),
        "late_readings": late,
        "quarantine_reasons": dict(sorted(reasons.items())),
        "affected_building_days": [f"{b}|{d.isoformat()}" for b, d in
                                   sorted(affected_building_days(result.changed_keys, meters))],
    }
    total = sum(result.count(o) for o in OUTCOMES)
    report["outcomes_add_up"] = total == report["events_received"]
    return report


def affected_building_days(keys, meters: dict[str, Meter]) -> set[tuple[str, date]]:
    return {(meters[m].building_id, local_date(start)) for m, start in keys}


# ------------------------------------------------------------------- Gold
def gold_row(meter: Meter, day: date, readings: list[Revision], batch_id: str = "") -> dict:
    """One building/local-date row from that day's *current* readings."""
    accepted = len({r.interval_start for r in readings})
    total = sum((r.kwh for r in readings), Decimal("0")).quantize(KWH_Q) if accepted else None
    spikes = sum(1 for r in readings if r.kwh > meter.high_kwh_threshold)
    coverage = (Decimal(accepted) * 100 / INTERVALS_PER_DAY).quantize(PCT_Q, rounding=ROUND_HALF_UP)
    if accepted == 0:
        completeness = "NO_DATA"
    elif accepted < INTERVALS_PER_DAY:
        completeness = "PARTIAL"
    else:
        completeness = "COMPLETE"
    return {"building_id": meter.building_id, "building_name": meter.building_name, "local_date": day,
            "expected_intervals": INTERVALS_PER_DAY, "accepted_intervals": accepted,
            "missing_intervals": INTERVALS_PER_DAY - accepted, "total_kwh": total, "spike_intervals": spikes,
            "high_kwh_threshold": meter.high_kwh_threshold, "coverage_pct": coverage,
            "completeness": completeness, "total_is_partial": accepted < INTERVALS_PER_DAY,
            "last_updated_batch": batch_id}


def gold_table(current: list[Revision], meters: dict[str, Meter], days: list[date]) -> list[dict]:
    by_meter_day: dict[tuple[str, date], list[Revision]] = {}
    for reading in current:
        by_meter_day.setdefault((reading.meter_id, local_date(reading.interval_start)), []).append(reading)
    rows = [gold_row(meter, day, by_meter_day.get((meter.meter_id, day), []))
            for meter in meters.values() for day in days]
    return sorted(rows, key=lambda r: (r["building_id"], r["local_date"]))


def window_summary(current: list[Revision], meter: Meter, start: datetime, intervals: int) -> dict:
    """Totals for an arbitrary window (used by the guide's four-interval example)."""
    end = start + intervals * INTERVAL
    rows = [r for r in current if r.meter_id == meter.meter_id and start <= r.interval_start < end]
    total = sum((r.kwh for r in rows), Decimal("0")).quantize(KWH_Q)
    return {"meter_id": meter.meter_id, "window_start": start, "intervals": intervals,
            "accepted_intervals": len(rows), "total_kwh": total,
            "coverage_pct": (Decimal(len(rows)) * 100 / intervals).quantize(PCT_Q, rounding=ROUND_HALF_UP),
            "spike_intervals": sum(1 for r in rows if r.kwh > meter.high_kwh_threshold)}


# --------------------------------------------------------------- Features
def prediction_grid(meters: dict[str, Meter], schedule, prediction_times) -> list[dict]:
    """Rows keyed by meter_id + prediction_at, with the windows each feature may use.

    ``window_end`` is the start of the interval that is still running at
    prediction time, so every interval before it has ended.
    """
    grid = []
    for meter in meters.values():
        for at in prediction_times:
            window_end = floor_interval(at)
            local = at.astimezone(LOCAL_TZ)
            grid.append({"meter_id": meter.meter_id, "building_id": meter.building_id, "prediction_at": at,
                         "window_start": window_end - FEATURE_WINDOW_INTERVALS * INTERVAL,
                         "window_end": window_end, "lookback_start": at - LAST_KNOWN_LOOKBACK,
                         "is_operating_hours": is_operating(schedule, meter.building_id, at),
                         "hour_local": local.hour, "weekday_local": WEEKDAYS[local.weekday()]})
    return sorted(grid, key=lambda g: (g["meter_id"], g["prediction_at"]))


def known_as_of(revisions: list[Revision], meter_id: str, at: datetime, window_end: datetime,
                lookback_start: datetime) -> dict[datetime, Revision]:
    """For each ended interval, the highest revision that was available at ``at``."""
    known: dict[datetime, Revision] = {}
    for r in revisions:
        if (r.meter_id == meter_id and r.available_at <= at
                and lookback_start <= r.interval_start < window_end):
            if r.interval_start not in known or r.revision > known[r.interval_start].revision:
                known[r.interval_start] = r
    return known


def feature_row(grid_row: dict, revisions: list[Revision]) -> dict:
    known = known_as_of(revisions, grid_row["meter_id"], grid_row["prediction_at"],
                        grid_row["window_end"], grid_row["lookback_start"])
    window = [known[t].kwh for t in sorted(known) if t >= grid_row["window_start"]]
    last_start = max(known) if known else None
    row = {key: grid_row[key] for key in ("meter_id", "building_id", "prediction_at")}
    row.update({
        "last_known_interval_start": last_start,
        "last_known_kwh": known[last_start].kwh if known else None,
        "minutes_since_last_known": (int((grid_row["prediction_at"] - last_start).total_seconds() // 60)
                                     - INTERVAL_MINUTES) if known else None,
        "avg_4_intervals_kwh": ((sum(window, Decimal("0")) / len(window)).quantize(KWH_Q, rounding=ROUND_HALF_UP)
                                if window else None),
        "readings_in_window": len(window),
        "window_complete": len(window) == FEATURE_WINDOW_INTERVALS,
        "is_operating_hours": grid_row["is_operating_hours"],
        "hour_local": grid_row["hour_local"],
        "weekday_local": grid_row["weekday_local"],
    })
    return row


def feature_table(grid: list[dict], revisions: list[Revision]) -> list[dict]:
    by_meter: dict[str, list[Revision]] = {}
    for r in revisions:
        by_meter.setdefault(r.meter_id, []).append(r)
    return [feature_row(g, by_meter.get(g["meter_id"], [])) for g in grid]


def label_table(grid: list[dict], current: list[Revision]) -> list[dict]:
    """Optional next-hour target, built separately from the final current values.

    It is stored in its own table and is never an input to ``feature_table``.
    """
    by_meter: dict[str, dict[datetime, Decimal]] = {}
    for r in current:
        by_meter.setdefault(r.meter_id, {})[r.interval_start] = r.kwh
    rows = []
    for g in grid:
        values = [v for t, v in by_meter.get(g["meter_id"], {}).items()
                  if g["window_end"] <= t < g["window_end"] + FEATURE_WINDOW_INTERVALS * INTERVAL]
        rows.append({"meter_id": g["meter_id"], "prediction_at": g["prediction_at"],
                     "target_next_hour_kwh": sum(values, Decimal("0")).quantize(KWH_Q) if values else None,
                     "target_intervals_known": len(values)})
    return rows


# --------------------------------------------------------------- comparison
def canonical(value) -> str:
    """Stable text form used to compare Spark output with the reference."""
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, Decimal):
        return format(value.quantize(KWH_Q, rounding=ROUND_HALF_UP), "f")
    if isinstance(value, datetime):
        if value.tzinfo is None:          # Spark returns naive values; this project keeps them in UTC
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(value, date):
        return value.isoformat()
    return str(value)


def rows_digest(rows: list[dict], columns: list[str]) -> str:
    lines = sorted("|".join(canonical(row[c]) for c in columns) for row in rows)
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()
