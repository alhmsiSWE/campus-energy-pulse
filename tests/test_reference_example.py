"""The guide's reference example and the acceptance cases, on the small test set."""
import json
from decimal import Decimal

from cep.config import parse_utc
from cep.reference import ReferencePipeline
from cep.rules import canonical, window_summary

WINDOW_START = parse_utc("2026-06-07T07:00:00Z")


def summary(pipeline):
    return window_summary(pipeline.state.current_rows(), pipeline.meters["T1"], WINDOW_START, 4)


def test_before_correction_and_late_reading(sample):
    pipe = ReferencePipeline(sample).run(until="test_batch_02")
    s = summary(pipe)
    assert s["total_kwh"] == Decimal("22.000") and s["coverage_pct"] == Decimal("50.00")
    assert len(pipe.quarantine) == 1


def test_final_result_matches_the_guide(sample):
    pipe = ReferencePipeline(sample).run()
    s = summary(pipe)
    expected = json.loads((sample.folder / "expected.json").read_text())["example_window"]["final"]
    assert canonical(s["total_kwh"]) == canonical(Decimal(expected["total_kwh"]))   # 50 kWh
    assert s["coverage_pct"] == Decimal(expected["coverage_pct"])                    # 75 %
    assert s["spike_intervals"] == expected["spike_intervals"] == 1
    assert len(pipe.quarantine) == expected["quarantined"] == 1
    assert pipe.quarantine[0]["reason"] == "NEGATIVE_KWH"


def test_batch_outcomes_match_expected(sample):
    pipe = ReferencePipeline(sample).run()
    expected = json.loads((sample.folder / "expected.json").read_text())["batch_outcomes"]
    for batch_id, counts in expected.items():
        result = pipe.results[batch_id]
        assert {o: result.count(o) for o in counts} == counts


def test_final_gold_matches_expected(sample):
    pipe = ReferencePipeline(sample).run()
    expected = json.loads((sample.folder / "expected.json").read_text())["final_gold"]
    got = {(r["building_id"], r["local_date"].isoformat()): r for r in pipe.gold()}
    for row in expected:
        actual = got[(row["building_id"], row["local_date"])]
        for column in ("accepted_intervals", "spike_intervals", "completeness"):
            assert actual[column] == row[column]
        assert canonical(actual["total_kwh"]) == canonical(None if row["total_kwh"] is None
                                                           else Decimal(row["total_kwh"]))
        assert actual["coverage_pct"] == Decimal(row["coverage_pct"])


def test_replay_same_batch_changes_nothing(sample):
    pipe = ReferencePipeline(sample).run()
    gold_before = pipe.gold()
    assert pipe.process("test_batch_01")["status"] == "SKIPPED_ALREADY_COMPLETED"
    report = pipe.process("redelivery", sample.batch("test_batch_01").file,
                          parse_utc("2026-06-08T07:00:00Z"))
    assert report["duplicate_events"] == report["events_received"] == 6
    assert report["new_readings"] == report["corrected_readings"] == 0
    assert pipe.gold() == gold_before


def test_resume_gives_the_same_result_as_a_full_run(sample):
    full = ReferencePipeline(sample).run()
    first = ReferencePipeline(sample).run(until="test_batch_02")
    # "restart": a new object that only knows the saved state and checkpoint
    resumed = ReferencePipeline(sample)
    resumed.state, resumed.completed = first.state, dict(first.completed)
    resumed.run()
    assert resumed.gold() == full.gold() and resumed.features() == full.features()


def test_correction_changes_only_the_affected_building(sample):
    before = ReferencePipeline(sample).run(until="test_batch_02").gold()
    after = ReferencePipeline(sample).run(until="test_batch_03").gold()
    by_key = lambda rows: {(r["building_id"], r["local_date"]): r for r in rows}  # noqa: E731
    b, a = by_key(before), by_key(after)
    tb1, tb2 = [k for k in b if k[0] == "TB1"][0], [k for k in b if k[0] == "TB2"][0]
    assert (b[tb1]["total_kwh"], a[tb1]["total_kwh"]) == (Decimal("22.000"), Decimal("26.000"))
    assert b[tb2] == a[tb2]


def test_older_revision_does_not_bring_back_the_old_value(sample):
    pipe = ReferencePipeline(sample).run()
    current = pipe.state.current(("T1", parse_utc("2026-06-07T07:15:00Z")))
    assert (current.revision, current.kwh) == (2, Decimal("16.000"))


def test_late_reading_counts_on_its_own_interval_day(sample):
    before = {(r["building_id"], r["local_date"].isoformat()): r
              for r in ReferencePipeline(sample).run(until="test_batch_03").gold()}
    after = {(r["building_id"], r["local_date"].isoformat()): r for r in ReferencePipeline(sample).run().gold()}
    assert before[("TB1", "2026-06-07")]["accepted_intervals"] == 2
    assert after[("TB1", "2026-06-07")]["accepted_intervals"] == 3      # coverage improved
    assert after[("TB1", "2026-06-08")]["accepted_intervals"] == 0      # not counted on arrival day


def test_no_future_leakage_in_features(sample):
    early = ReferencePipeline(sample).run(until="test_batch_02")
    cutoff = sample.batch("test_batch_03").available_at
    times = [t for t in sample.prediction_times if t < cutoff]
    rows_then = early.features(times)
    rows_now = ReferencePipeline(sample).run().features(times)   # after the correction and the late reading
    assert rows_then == rows_now
