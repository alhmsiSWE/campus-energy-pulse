"""The generator is reproducible and the demo contains every scripted situation."""
import hashlib
from decimal import Decimal

from cep.generator import write_demo
from cep.reference import ReferencePipeline


def folder_digest(folder):
    digest = hashlib.sha256()
    for path in sorted(p for p in folder.rglob("*") if p.is_file()):
        digest.update(path.relative_to(folder).as_posix().encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


def test_same_seed_gives_identical_files(tmp_path):
    a = write_demo(tmp_path / "a")
    b = write_demo(tmp_path / "b")
    assert folder_digest(a) == folder_digest(b)


def test_each_reading_is_an_interval_amount_not_a_cumulative_total(demo):
    pipe = ReferencePipeline(demo).run()
    values = [r.kwh for r in pipe.state.current_rows() if r.meter_id == "M01"]
    assert max(values) < Decimal("40")        # a cumulative meter would grow without limit


def test_demo_contains_every_scripted_situation(demo):
    pipe = ReferencePipeline(demo).run()
    totals = {}
    for report in pipe.reports.values():
        assert report["outcomes_add_up"]
        for key, value in report.items():
            if isinstance(value, int) and not isinstance(value, bool):
                totals[key] = totals.get(key, 0) + value
    assert totals["duplicate_events"] == 37          # 36 from the redelivered batch + 1 inside batch 15
    assert totals["rejected_quarantined"] == 8
    assert totals["conflicts_logged"] == 1
    assert totals["corrected_readings"] == 3
    assert totals["stale_revisions_ignored"] == 1
    assert totals["late_readings"] == 15             # 12 late library readings + 3 late corrections
    gold = {(r["building_id"], r["local_date"].isoformat()): r for r in pipe.gold()}
    assert gold[("B02", "2026-06-13")]["completeness"] == "NO_DATA"
    assert gold[("B02", "2026-06-13")]["total_kwh"] is None
    assert gold[("B03", "2026-06-12")]["total_kwh"] == Decimal("0.000")
    assert gold[("B03", "2026-06-12")]["completeness"] == "COMPLETE"
    assert gold[("B01", "2026-06-08")]["accepted_intervals"] == 88
    assert gold[("B02", "2026-06-08")]["accepted_intervals"] == 96        # after the late batch
    assert gold[("B02", "2026-06-09")]["spike_intervals"] == 0             # 25.00 equals the threshold
    assert gold[("B01", "2026-06-10")]["spike_intervals"] == 3


def test_demo_late_batch_improves_coverage_of_the_original_day(demo):
    before = {(r["building_id"], r["local_date"].isoformat()): r
              for r in ReferencePipeline(demo).run(until="demo_batch_027").gold()}
    assert before[("B02", "2026-06-08")]["accepted_intervals"] == 84
    assert before[("B02", "2026-06-08")]["completeness"] == "PARTIAL"


def test_demo_features_never_change_for_past_prediction_times(demo):
    # Everything the pipeline knew until demo_batch_029 ...
    cutoff = demo.batch("demo_batch_030").available_at
    times = [t for t in demo.prediction_times if t < cutoff]
    partial = ReferencePipeline(demo).run(until="demo_batch_029")
    # ... must give the same historical rows after the late batch and the corrections arrive.
    full = ReferencePipeline(demo).run()
    assert partial.features(times) == full.features(times)
