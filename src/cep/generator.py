"""Reproducible simulated data (fixed random seed).

Two datasets are written:

``data/sample`` — the small TEST SET with known results. It reproduces the
guide's four-interval example (final 50 kWh, 75 % coverage, 1 spike,
1 quarantined record) and adds a second building that must stay unaffected.

``data/demo`` — the larger DEMO: 3 buildings x 1 meter, 7 local days of
15-minute readings, delivered in 3-hour micro-batches, with scripted
problems: duplicates, a redelivered batch, late readings, corrections,
a same-revision conflict, invalid records, a gap, a zero-consumption day
and a day with no readings at all.

Nothing here is real university or personal data.
"""
from __future__ import annotations

import csv
import json
import math
import random
from datetime import date, datetime, timedelta
from pathlib import Path

from .config import INTERVAL, LOCAL_TZ, UTC, WEEKDAYS, iso_z, local_day_bounds
from .rules import is_operating, load_registry, load_schedule

DEMO_SEED = 20260607


# ------------------------------------------------------------------ helpers
def _event(event_id, meter_id, interval_start, received_at, kwh, revision=1) -> dict:
    return {"event_id": event_id, "meter_id": meter_id, "interval_start": iso_z(interval_start),
            "received_at": iso_z(received_at), "kwh": kwh, "revision": revision}


def _line(event: dict) -> str:
    return json.dumps(event, separators=(", ", ": "))


def _write_lines(path: Path, lines: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def _write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def _local(day: date, hhmm: str) -> datetime:
    hours, minutes = map(int, hhmm.split(":"))
    return datetime(day.year, day.month, day.day, hours, minutes, tzinfo=LOCAL_TZ).astimezone(UTC)


def _schedule_rows(building_id: str, hours: dict[str, tuple[str, str] | None]) -> list[list]:
    rows = []
    for weekday in WEEKDAYS:
        window = hours.get(weekday)
        rows.append([building_id, weekday, window[0] if window else "", window[1] if window else ""])
    return rows


def _meta(folder: Path, name: str, start: date, days: int, prediction_times, description: str) -> None:
    (folder / "dataset.json").write_text(json.dumps({
        "name": name, "timezone": "Asia/Riyadh", "period_start_local": start.isoformat(), "days": days,
        "interval_minutes": 15, "prediction_times": [iso_z(t) for t in prediction_times],
        "description": description}, indent=2) + "\n", encoding="utf-8")


def _manifest(folder: Path, entries: list[dict]) -> None:
    entries = sorted(entries, key=lambda e: (e["available_at"], e["batch_id"]))
    (folder / "batch_manifest.json").write_text(json.dumps(entries, indent=2) + "\n", encoding="utf-8")


# --------------------------------------------------------------- test set
def write_sample(folder: str | Path) -> Path:
    folder = Path(folder)
    day = date(2026, 6, 7)
    _write_csv(folder / "meter_registry.csv",
               ["meter_id", "building_id", "building_name", "building_type", "high_kwh_threshold"],
               [["T1", "TB1", "Test Building A", "academic", "20.00"],
                ["T2", "TB2", "Test Building B", "library", "20.00"]])
    working = {d: ("08:00", "17:00") for d in ("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday")}
    library = {d: ("09:00", "21:00") for d in WEEKDAYS if d != "Friday"}
    _write_csv(folder / "building_schedule.csv", ["building_id", "weekday", "open_local", "close_local"],
               _schedule_rows("TB1", working) + _schedule_rows("TB2", library))

    t = {m: _local(day, f"10:{m:02d}") for m in (0, 15, 30, 45)}   # 07:00Z ... 07:45Z
    end = {m: t[m] + INTERVAL for m in t}
    one = timedelta(minutes=1)
    first = _event("T1-0700-r1", "T1", t[0], end[0] + one, 10.0)
    batches = {
        "test_batch_01": ("2026-06-07T08:05:00Z", [
            first,
            _event("T1-0715-r1", "T1", t[15], end[15] + one, 12.0),
            _event("T2-0700-r1", "T2", t[0], end[0] + one, 8.0),
            _event("T2-0715-r1", "T2", t[15], end[15] + one, 9.0),
            _event("T2-0730-r1", "T2", t[30], end[30] + one, 11.0),
            _event("T2-0745-r1", "T2", t[45], end[45] + one, 7.0)]),
        "test_batch_02": ("2026-06-07T08:20:00Z", [
            first,                                                            # same event again
            _event("T1-0730-r1", "T1", t[30], end[30] + one, -4.0),           # invalid: negative
            _event("T2-0715-r1-b", "T2", t[15], end[15] + 2 * one, 99.0)]),   # same key+rev, new value
        "test_batch_03": ("2026-06-07T08:35:00Z", [
            _event("T1-0715-r2", "T1", t[15], datetime(2026, 6, 7, 8, 30, tzinfo=UTC), 16.0, 2)]),
        "test_batch_04": ("2026-06-08T06:00:00Z", [
            _event("T1-0745-r1", "T1", t[45], datetime(2026, 6, 8, 5, 58, tzinfo=UTC), 24.0),  # late
            _event("T1-0715-r1-resend", "T1", t[15], datetime(2026, 6, 8, 5, 58, tzinfo=UTC), 12.0)]),
    }
    entries = []
    for batch_id, (available_at, events) in batches.items():
        file = f"batches/{batch_id}.jsonl"
        _write_lines(folder / file, [_line(e) for e in events])
        entries.append({"batch_id": batch_id, "file": file, "available_at": available_at, "kind": "test"})
    _manifest(folder, entries)
    prediction_times = [datetime(2026, 6, 7, 8, 10, tzinfo=UTC), datetime(2026, 6, 7, 8, 25, tzinfo=UTC),
                        datetime(2026, 6, 7, 8, 40, tzinfo=UTC), datetime(2026, 6, 8, 6, 10, tzinfo=UTC)]
    _meta(folder, "sample", day, 2, prediction_times,
          "Small test set with known results (the guide's four-interval example plus an unaffected building).")
    expected = {
        "example_window": {"meter_id": "T1", "window_start": iso_z(t[0]), "intervals": 4,
                           "after_test_batch_02": {"total_kwh": "22.000", "coverage_pct": "50.00",
                                                   "spike_intervals": 0, "quarantined": 1},
                           "final": {"total_kwh": "50.000", "coverage_pct": "75.00",
                                     "spike_intervals": 1, "quarantined": 1}},
        "final_gold": [
            {"building_id": "TB1", "local_date": "2026-06-07", "accepted_intervals": 3, "total_kwh": "50.000",
             "spike_intervals": 1, "coverage_pct": "3.13", "completeness": "PARTIAL"},
            {"building_id": "TB1", "local_date": "2026-06-08", "accepted_intervals": 0, "total_kwh": None,
             "spike_intervals": 0, "coverage_pct": "0.00", "completeness": "NO_DATA"},
            {"building_id": "TB2", "local_date": "2026-06-07", "accepted_intervals": 4, "total_kwh": "35.000",
             "spike_intervals": 0, "coverage_pct": "4.17", "completeness": "PARTIAL"},
            {"building_id": "TB2", "local_date": "2026-06-08", "accepted_intervals": 0, "total_kwh": None,
             "spike_intervals": 0, "coverage_pct": "0.00", "completeness": "NO_DATA"}],
        "batch_outcomes": {
            "test_batch_01": {"NEW_READING": 6},
            "test_batch_02": {"DUPLICATE_EVENT": 1, "QUARANTINED": 1, "CONFLICT": 1},
            "test_batch_03": {"CORRECTED_READING": 1},
            "test_batch_04": {"NEW_READING": 1, "DUPLICATE_READING": 1}},
    }
    (folder / "expected.json").write_text(json.dumps(expected, indent=2) + "\n", encoding="utf-8")
    return folder


# ------------------------------------------------------------------- demo
DEMO_START = date(2026, 6, 7)   # a Sunday (first working day of the Saudi week)
DEMO_DAYS = 7
BLOCK = timedelta(hours=3)
ARRIVAL_DELAY = timedelta(minutes=5)

BUILDINGS = [
    # meter, building, name, type, threshold, off-hours base, open base, open amplitude, noise
    ("M01", "B01", "Engineering Hall", "academic", "30.00", 6.0, 18.0, 6.0, 1.5),
    ("M02", "B02", "Central Library", "library", "25.00", 4.5, 13.0, 4.0, 1.2),
    ("M03", "B03", "Sports Center", "sports", "40.00", 3.5, 26.0, 6.0, 2.0),
]
WEEK = ("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday")
SCHEDULES = {
    "B01": {d: ("07:00", "20:00") for d in WEEK},
    "B02": {**{d: ("08:00", "23:00") for d in WEEK}, "Saturday": ("12:00", "20:00")},
    "B03": {**{d: ("16:00", "23:00") for d in WEEKDAYS}, "Friday": ("14:00", "23:00")},
}


def write_demo(folder: str | Path, seed: int = DEMO_SEED) -> Path:
    folder = Path(folder)
    rng = random.Random(seed)
    _write_csv(folder / "meter_registry.csv",
               ["meter_id", "building_id", "building_name", "building_type", "high_kwh_threshold"],
               [[m, b, n, t, th] for m, b, n, t, th, *_ in BUILDINGS])
    _write_csv(folder / "building_schedule.csv", ["building_id", "weekday", "open_local", "close_local"],
               [row for b in ("B01", "B02", "B03") for row in _schedule_rows(b, SCHEDULES[b])])
    meters = load_registry(folder / "meter_registry.csv")
    schedule = load_schedule(folder / "building_schedule.csv", {m.building_id for m in meters.values()})
    days = [DEMO_START + timedelta(days=i) for i in range(DEMO_DAYS)]
    start, _ = local_day_bounds(days[0])
    _, finish = local_day_bounds(days[-1])

    # Scripted situations (local campus time).
    spikes = {("M01", _local(date(2026, 6, 10), "13:00")): 33.80, ("M01", _local(date(2026, 6, 10), "13:15")): 36.20,
              ("M01", _local(date(2026, 6, 10), "13:30")): 31.50, ("M02", _local(date(2026, 6, 7), "20:00")): 26.40,
              ("M02", _local(date(2026, 6, 9), "18:00")): 25.00,   # equal to the threshold: NOT a spike
              ("M03", _local(date(2026, 6, 11), "19:00")): 41.20, ("M03", _local(date(2026, 6, 11), "19:15")): 43.70}
    gap = {("M01", _local(date(2026, 6, 8), "13:00") + i * INTERVAL) for i in range(8)}          # never delivered
    late = {("M02", _local(date(2026, 6, 8), "06:00") + i * INTERVAL) for i in range(12)}        # delivered 2 days late
    offline_start, offline_end = local_day_bounds(date(2026, 6, 13))                              # M02 has no data
    shutdown_start, shutdown_end = local_day_bounds(date(2026, 6, 12))                            # M03 reads 0.00
    only_invalid = ("M01", _local(date(2026, 6, 9), "11:00"))                                     # only a bad reading arrives

    def kwh_for(meter_id: str, at: datetime) -> float:
        if (meter_id, at) in spikes:
            return spikes[(meter_id, at)]
        if meter_id == "M03" and shutdown_start <= at < shutdown_end:
            return 0.0
        _, building, _, _, _, off, base, amplitude, noise = next(b for b in BUILDINGS if b[0] == meter_id)
        local = (at + INTERVAL / 2).astimezone(LOCAL_TZ)
        if is_operating(schedule, building, at):
            day = schedule[(building, WEEKDAYS[local.weekday()])]
            opening, closing = (int(x[:2]) + int(x[3:]) / 60 for x in (day.open_local, day.close_local))
            phase = (local.hour + local.minute / 60 - opening) / (closing - opening)
            value = base + amplitude * math.sin(math.pi * phase) + rng.uniform(-noise, noise)
        else:
            value = off + rng.uniform(-noise / 2, noise / 2)
        return round(max(value, 0.0), 2)

    readings: dict[tuple[str, datetime], dict] = {}
    at = start
    while at < finish:
        for meter_id in ("M01", "M02", "M03"):
            value = kwh_for(meter_id, at)
            received = at + INTERVAL + timedelta(minutes=rng.randint(1, 4))
            readings[(meter_id, at)] = _event(f"{meter_id}-{at:%Y%m%d%H%M}-r1", meter_id, at, received, value)
        at += INTERVAL

    blocks = []
    block_start = start
    while block_start < finish:
        blocks.append((block_start, block_start + BLOCK))
        block_start += BLOCK

    entries, block_lines = [], {}
    for number, (b_start, b_end) in enumerate(blocks, start=1):
        lines = []
        for (meter_id, at), event in sorted(readings.items(), key=lambda kv: (kv[0][1], kv[0][0])):
            if not b_start <= at < b_end:
                continue
            key = (meter_id, at)
            if key in gap or key in late or key == only_invalid:
                continue
            if meter_id == "M02" and offline_start <= at < offline_end:
                continue
            lines.append(_line(event))
        block_lines[number] = (b_start, b_end, lines)

    def block_event(number: int, offset: int = 0) -> dict:
        return json.loads(block_lines[number][2][offset])

    def add(number: int, line: str) -> None:
        block_lines[number][2].append(line)

    # Invalid records and duplicates inside regular batches.
    e = block_event(5, 0)
    add(5, _line({**e, "event_id": "M99-unknown-005", "meter_id": "M99"}))
    e = block_event(12, 2)
    misaligned = json.loads(_line(e))
    misaligned.update(event_id="M03-misaligned-012", interval_start=e["interval_start"][:14] + "07:00Z")
    add(12, _line(misaligned))
    b20_start = block_lines[20][0]
    assert b20_start <= only_invalid[1] < block_lines[20][1], "the invalid-only reading must sit in block 20"
    original = readings[only_invalid]
    add(20, _line({**original, "event_id": "M01-negative-020", "kwh": -3.2}))
    e = block_event(27, 1)
    add(27, _line({**e, "event_id": "M02-null-kwh-027", "kwh": None}))
    e = block_event(33, 0)
    add(33, _line({**e, "event_id": "M01-text-kwh-033", "kwh": "abc"}))
    add(40, '{"event_id": "M01-broken-040", "meter_id": "M01", "interval_start": ')
    e = block_event(45, 2)
    add(45, _line({**e, "event_id": "M03-rev0-045", "revision": 0}))
    add(15, block_lines[15][2][4])                                     # exact duplicate line
    e = block_event(30, 5)
    add(31, _line({**e, "event_id": e["event_id"] + "-conflict", "kwh": round(e["kwh"] + 7.5, 2)}))

    for number, (b_start, b_end, lines) in block_lines.items():
        batch_id = f"demo_batch_{number:03d}"
        file = f"batches/{batch_id}.jsonl"
        _write_lines(folder / file, lines)
        entries.append({"batch_id": batch_id, "file": file, "available_at": iso_z(b_end + ARRIVAL_DELAY),
                        "kind": "regular", "note": f"readings for {iso_z(b_start)} to {iso_z(b_end)}"})

    # A whole batch delivered again (same file, new batch id).
    redelivery_at = block_lines[12][1] + timedelta(minutes=15)
    _write_lines(folder / "batches/demo_redelivery_010.jsonl", block_lines[10][2])
    entries.append({"batch_id": "demo_redelivery_010", "file": "batches/demo_redelivery_010.jsonl",
                    "available_at": iso_z(redelivery_at), "kind": "redelivery",
                    "note": "exact copy of demo_batch_010 sent again by the provider"})

    # Late readings for Central Library, Monday 06:00-08:45, delivered on Wednesday.
    late_at = _local(date(2026, 6, 10), "10:20")
    late_lines = [_line({**readings[key], "received_at": iso_z(late_at - timedelta(minutes=5))})
                  for key in sorted(late, key=lambda k: k[1])]
    _write_lines(folder / "batches/demo_late_001.jsonl", late_lines)
    entries.append({"batch_id": "demo_late_001", "file": "batches/demo_late_001.jsonl",
                    "available_at": iso_z(late_at), "kind": "late",
                    "note": "Central Library readings for 2026-06-08 06:00-08:45 local, delivered two days late"})

    # Provider corrections.
    fix_at = _local(date(2026, 6, 11), "12:20")
    sent = fix_at - timedelta(minutes=5)
    k1, k2, k3 = (("M01", _local(date(2026, 6, 9), hhmm)) for hhmm in ("10:00", "10:15", "10:30"))
    k4 = ("M03", _local(date(2026, 6, 11), "02:00"))
    corrections = [
        _event(f"M01-{k1[1]:%Y%m%d%H%M}-r2", "M01", k1[1], sent, 31.40, 2),                   # becomes a spike
        _event(f"M01-{k2[1]:%Y%m%d%H%M}-r2", "M01", k2[1], sent, round(readings[k2]["kwh"] - 2.0, 2), 2),
        _event(f"M01-{k3[1]:%Y%m%d%H%M}-r3", "M01", k3[1], sent, -5.00, 3),                   # invalid revision
        _event(f"M01-{k1[1]:%Y%m%d%H%M}-r1-resend", "M01", k1[1], sent, readings[k1]["kwh"], 1),  # old value again
        _event(f"M03-{k4[1]:%Y%m%d%H%M}-r3", "M03", k4[1], sent, round(readings[k4]["kwh"] + 1.1, 2), 3),
        _event(f"M03-{k4[1]:%Y%m%d%H%M}-r2", "M03", k4[1], sent, round(readings[k4]["kwh"] + 0.6, 2), 2),  # arrives after r3
    ]
    _write_lines(folder / "batches/demo_corrections_001.jsonl", [_line(c) for c in corrections])
    entries.append({"batch_id": "demo_corrections_001", "file": "batches/demo_corrections_001.jsonl",
                    "available_at": iso_z(fix_at), "kind": "correction",
                    "note": "meter provider revisions for Engineering Hall and Sports Center"})

    _manifest(folder, entries)
    prediction_times = [b_end + timedelta(minutes=10) for _, b_end in blocks]
    _meta(folder, "demo", DEMO_START, DEMO_DAYS, prediction_times,
          f"Demo data: 3 buildings, {DEMO_DAYS} local days, 3-hour micro-batches, seed {seed}.")
    return folder


if __name__ == "__main__":   # pragma: no cover
    import sys
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("data")
    print(write_sample(root / "sample"))
    print(write_demo(root / "demo"))
