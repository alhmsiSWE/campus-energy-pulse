"""Unit tests for each transformation rule."""
import json
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from cep import rules
from cep.config import parse_utc

UTC = timezone.utc
METERS = {"M1"}
AT = datetime(2026, 6, 7, 12, 0, tzinfo=UTC)


def line(**overrides):
    event = {"event_id": "e1", "meter_id": "M1", "interval_start": "2026-06-07T07:00:00Z",
             "received_at": "2026-06-07T07:16:00Z", "kwh": 10.5, "revision": 1}
    event.update(overrides)
    return json.dumps({k: v for k, v in event.items() if v is not ...})


@pytest.mark.parametrize("raw, reason", [
    ("{not json", "MALFORMED_JSON"),
    ("[1, 2]", "MALFORMED_JSON"),
    (line(kwh=...), "MISSING_FIELD:kwh"),
    (line(kwh=None), "MISSING_FIELD:kwh"),
    (line(meter_id=""), "MISSING_FIELD:meter_id"),
    (line(interval_start="yesterday"), "BAD_TIMESTAMP:interval_start"),
    (line(interval_start="2026-06-07T07:00:00"), "BAD_TIMESTAMP:interval_start"),   # no zone
    (line(interval_start="2026-06-07T07:07:00Z"), "NOT_ALIGNED_15MIN"),
    (line(interval_start="2026-06-07T07:00:30Z"), "NOT_ALIGNED_15MIN"),
    (line(meter_id="M9"), "UNKNOWN_METER"),
    (line(kwh="10.5"), "BAD_KWH_NOT_A_NUMBER"),
    (line(kwh=True), "BAD_KWH_NOT_A_NUMBER"),
    (line(kwh=-0.01), "NEGATIVE_KWH"),
    (line(revision=0), "BAD_REVISION"),
    (line(revision=1.5), "BAD_REVISION"),
    (line(received_at="2026-06-07T07:10:00Z"), "RECEIVED_BEFORE_INTERVAL_END"),
])
def test_validation_reasons(raw, reason):
    assert rules.validate_line(raw, METERS).reason == reason


def test_valid_event_is_normalised_to_utc():
    check = rules.validate_line(line(interval_start="2026-06-07T10:00:00+03:00", kwh=0), METERS)
    assert check.reason is None
    assert check.event.interval_start == parse_utc("2026-06-07T07:00:00Z")
    assert check.event.kwh == Decimal("0.000")          # zero is a valid reading, not missing


def test_payload_hash_ignores_key_order_and_spacing():
    a = '{"a": 1, "b": 2}'
    b = '{"b":2,"a":1}'
    assert rules.payload_sha256(a) == rules.payload_sha256(b)


def classify(*lines, state=None, batch="b1"):
    state = state or rules.SilverState()
    return rules.classify_batch(list(lines), batch, AT, METERS, state), state


def outcomes(result):
    return [o["outcome"] for o in result.outcomes]


def test_redelivered_event_is_dropped_but_changed_content_is_quarantined():
    result, state = classify(line(), line())
    assert outcomes(result) == ["NEW_READING", "DUPLICATE_EVENT"]
    again, _ = classify(line(kwh=11.0), state=state, batch="b2")
    assert outcomes(again) == ["QUARANTINED"]
    assert again.quarantine_rows[0]["reason"] == "EVENT_ID_REUSED_WITH_DIFFERENT_CONTENT"


def test_same_key_same_revision_different_value_is_a_conflict_and_not_applied():
    result, state = classify(line(), line(event_id="e2", kwh=99.0))
    assert outcomes(result) == ["NEW_READING", "CONFLICT"]
    key = ("M1", parse_utc("2026-06-07T07:00:00Z"))
    assert state.current(key).kwh == Decimal("10.500")
    assert result.conflict_rows[0]["rejected_kwh"] == Decimal("99.000")


def test_same_key_same_revision_same_value_is_a_duplicate_reading():
    result, _ = classify(line(), line(event_id="e2"))
    assert outcomes(result) == ["NEW_READING", "DUPLICATE_READING"]


def test_highest_valid_revision_wins_and_older_or_invalid_ones_never_overwrite():
    result, state = classify(
        line(),                                              # r1 = 10.5
        line(event_id="e3", revision=3, kwh=13.0),           # r3
        line(event_id="e2", revision=2, kwh=12.0),           # r2 arrives after r3
        line(event_id="e4", revision=4, kwh=-1.0),           # invalid r4
        line(event_id="e1b", revision=1, kwh=10.5))          # old value resent
    assert outcomes(result) == ["NEW_READING", "CORRECTED_READING", "STALE_REVISION",
                                "QUARANTINED", "DUPLICATE_READING"]
    key = ("M1", parse_utc("2026-06-07T07:00:00Z"))
    assert state.current(key).revision == 3 and state.current(key).kwh == Decimal("13.000")
    assert sorted(state.revisions[key]) == [1, 2, 3]       # history keeps every valid revision


def test_every_message_gets_exactly_one_outcome():
    result, _ = classify(line(), line(), "{bad", line(event_id="e2", meter_id="M9"))
    meters = {"M1": rules.Meter("M1", "B1", "Building", "x", Decimal("20"))}
    report = rules.batch_report(result, meters, "f.jsonl")
    assert report["events_received"] == 4 and report["outcomes_add_up"]
    assert report["rejected_quarantined"] == 2


def test_late_flag_uses_pipeline_arrival_time():
    late_at = datetime(2026, 6, 8, 6, 0, tzinfo=UTC)
    result = rules.classify_batch([line()], "b", late_at, METERS, rules.SilverState())
    assert result.new_revisions[0].is_late
    on_time = rules.classify_batch([line()], "b", datetime(2026, 6, 7, 8, 0, tzinfo=UTC), METERS, rules.SilverState())
    assert not on_time.new_revisions[0].is_late


def test_spike_is_strictly_greater_than_threshold_and_no_data_is_not_zero():
    meter = rules.Meter("M1", "B1", "Building", "x", Decimal("20.000"))
    day = parse_utc("2026-06-07T07:00:00Z")

    def reading(minute, kwh):
        return rules.Revision("M1", day.replace(minute=minute), 1, Decimal(kwh), "e", day, "b", day, False)

    row = rules.gold_row(meter, day.date(), [reading(0, "20.000"), reading(15, "20.001")])
    assert row["spike_intervals"] == 1
    assert row["completeness"] == "PARTIAL" and row["total_is_partial"]
    empty = rules.gold_row(meter, day.date(), [])
    assert empty["total_kwh"] is None and empty["completeness"] == "NO_DATA"
    zero = rules.gold_row(meter, day.date(), [reading(0, "0")])
    assert zero["total_kwh"] == Decimal("0.000") and zero["completeness"] == "PARTIAL"


def test_closed_day_and_operating_hours(sample):
    meters = rules.load_registry(sample.registry_path)
    schedule = rules.load_schedule(sample.schedule_path, {m.building_id for m in meters.values()})
    assert schedule[("TB1", "Friday")].is_closed
    # 11:10 local on Sunday 2026-06-07 is inside 08:00-17:00
    assert rules.is_operating(schedule, "TB1", parse_utc("2026-06-07T08:10:00Z"))
    # Friday 2026-06-12 at noon local: closed
    assert not rules.is_operating(schedule, "TB1", parse_utc("2026-06-12T09:00:00Z"))
    # close time is exclusive: 17:00 local is outside
    assert not rules.is_operating(schedule, "TB1", parse_utc("2026-06-07T14:00:00Z"))


def test_schedule_must_cover_every_weekday(tmp_path):
    path = tmp_path / "s.csv"
    path.write_text("building_id,weekday,open_local,close_local\nB1,Monday,08:00,17:00\n")
    with pytest.raises(ValueError):
        rules.load_schedule(path, {"B1"})
