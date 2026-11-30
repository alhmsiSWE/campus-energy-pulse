"""Check the join / window logic of the Spark SQL (Gold, features, labels) without Spark.

The three queries in ``spark_pipeline.py`` are run on SQLite after translating
the few Spark-only functions, against tables built from the Python reference
state. Their results must equal ``rules.gold_table`` / ``feature_table`` /
``label_table``. The notebook repeats the comparison on real Spark output.
"""
import re
import sqlite3
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest

from cep import rules
from cep.config import INTERVAL, INTERVALS_PER_DAY, LOCAL_TZ
from cep.reference import ReferencePipeline
from cep.spark_pipeline import FEATURES_SQL, GOLD_SQL, LABELS_SQL

UTC = timezone.utc
FMT = "%Y-%m-%d %H:%M:%S"


def ts(value):
    return value.astimezone(UTC).strftime(FMT)


def translate(sql: str) -> str:
    sql = re.sub(r"CAST\(([^()]*(?:\([^()]*\))*[^()]*) AS DECIMAL\(\d+,\s*(\d)\)\)", r"ROUND(\1, \2)", sql)
    sql = sql.replace(" DIV ", " / ")
    return sql


def connect():
    db = sqlite3.connect(":memory:")
    db.create_function("from_utc_timestamp", 2,
                       lambda t, tz: (datetime.strptime(t, FMT) + timedelta(hours=3)).strftime(FMT))
    db.create_function("to_date", 1, lambda t: t[:10])
    db.create_function("unix_timestamp", 1,
                       lambda t: None if t is None else int(datetime.strptime(t, FMT).replace(tzinfo=UTC).timestamp()))
    return db


def load(db, name, columns, rows):
    db.execute(f"CREATE TABLE {name} ({', '.join(columns)})")
    db.executemany(f"INSERT INTO {name} VALUES ({', '.join('?' * len(columns))})", rows)


def num(value):
    return None if value is None else float(value)


@pytest.fixture(scope="module")
def setup(demo):
    pipe = ReferencePipeline(demo).run()
    db = connect()
    current = pipe.state.current_rows()
    load(db, "cep_current", ["meter_id", "interval_start", "revision", "kwh"],
         [(r.meter_id, ts(r.interval_start), r.revision, float(r.kwh)) for r in current])
    load(db, "cep_revisions", ["meter_id", "interval_start", "revision", "kwh", "available_at"],
         [(r.meter_id, ts(r.interval_start), r.revision, float(r.kwh), ts(r.available_at))
          for r in pipe.state.all_revisions()])
    load(db, "cep_dim_meter", ["meter_id", "building_id", "high_kwh_threshold"],
         [(m.meter_id, m.building_id, float(m.high_kwh_threshold)) for m in pipe.meters.values()])
    load(db, "cep_spine", ["building_id", "building_name", "local_date", "expected_intervals", "high_kwh_threshold"],
         [(m.building_id, m.building_name, d.isoformat(), INTERVALS_PER_DAY, float(m.high_kwh_threshold))
          for m in pipe.meters.values() for d in demo.local_dates])
    grid = pipe.grid()
    load(db, "cep_grid", ["meter_id", "building_id", "prediction_at", "window_start", "window_end", "lookback_start",
                          "label_end", "is_operating_hours", "hour_local", "weekday_local"],
         [(g["meter_id"], g["building_id"], ts(g["prediction_at"]), ts(g["window_start"]), ts(g["window_end"]),
           ts(g["lookback_start"]), ts(g["window_end"] + 4 * INTERVAL), int(g["is_operating_hours"]),
           g["hour_local"], g["weekday_local"]) for g in grid])
    return pipe, db


def query(db, sql):
    cursor = db.execute(translate(sql))
    names = [c[0] for c in cursor.description]
    return [dict(zip(names, row)) for row in cursor.fetchall()]


def test_gold_sql_matches_reference(setup):
    pipe, db = setup
    got = {(r["building_id"], r["local_date"]): r for r in query(db, GOLD_SQL)}
    for expected in pipe.gold():
        row = got[(expected["building_id"], expected["local_date"].isoformat())]
        assert row["accepted_intervals"] == expected["accepted_intervals"]
        assert row["missing_intervals"] == expected["missing_intervals"]
        assert row["spike_intervals"] == expected["spike_intervals"]
        assert row["completeness"] == expected["completeness"]
        assert bool(row["total_is_partial"]) == expected["total_is_partial"]
        assert num(row["total_kwh"]) == pytest.approx(num(expected["total_kwh"]))
        assert num(row["coverage_pct"]) == pytest.approx(num(expected["coverage_pct"]))


def test_features_sql_matches_reference(setup):
    pipe, db = setup
    got = {(r["meter_id"], r["prediction_at"]): r for r in query(db, FEATURES_SQL)}
    expected_rows = pipe.features()
    assert len(got) == len(expected_rows)
    for expected in expected_rows:
        row = got[(expected["meter_id"], ts(expected["prediction_at"]))]
        last = expected["last_known_interval_start"]
        assert row["last_known_interval_start"] == (ts(last) if last else None)
        assert num(row["last_known_kwh"]) == pytest.approx(num(expected["last_known_kwh"]))
        assert row["minutes_since_last_known"] == expected["minutes_since_last_known"]
        assert num(row["avg_4_intervals_kwh"]) == pytest.approx(num(expected["avg_4_intervals_kwh"]), abs=1.5e-3)  # SQLite rounds binary floats
        assert row["readings_in_window"] == expected["readings_in_window"]
        assert bool(row["window_complete"]) == expected["window_complete"]


def test_labels_sql_matches_reference(setup):
    pipe, db = setup
    got = {(r["meter_id"], r["prediction_at"]): r for r in query(db, LABELS_SQL)}
    for expected in pipe.labels():
        row = got[(expected["meter_id"], ts(expected["prediction_at"]))]
        assert num(row["target_next_hour_kwh"]) == pytest.approx(num(expected["target_next_hour_kwh"]))
        assert row["target_intervals_known"] == expected["target_intervals_known"]


def test_local_date_matches_python():
    t = datetime(2026, 6, 7, 21, 30, tzinfo=UTC)          # 00:30 local on 2026-06-08
    assert (t.astimezone(LOCAL_TZ)).date().isoformat() == "2026-06-08"
    assert Decimal("1") == Decimal("1.000")
