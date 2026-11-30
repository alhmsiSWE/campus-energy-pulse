"""The six acceptance tests from the guide, run on the real Spark/Delta pipeline.

They use the small test set (``data/sample``) because its results are known
in advance. Every check records the expected value, the observed value and
whether they match, so the evidence file shows *why* a test passed.
"""
from __future__ import annotations

import shutil
from decimal import Decimal
from pathlib import Path

from . import rules
from .config import BatchEntry, Dataset, local_date, parse_utc
from .reference import ReferencePipeline
from .spark_pipeline import SimulatedCrash, SparkPipeline

WINDOW_START = parse_utc("2026-06-07T07:00:00Z")
CORRECTED_KEY = ("T1", parse_utc("2026-06-07T07:15:00Z"))
INVALID_KEY = ("T1", parse_utc("2026-06-07T07:30:00Z"))
LATE_KEY = ("T1", parse_utc("2026-06-07T07:45:00Z"))

DIGEST_COLUMNS = {
    "current": ["meter_id", "interval_start", "revision", "kwh", "event_id", "batch_id", "available_at", "is_late"],
    "revisions": ["meter_id", "interval_start", "revision", "kwh", "event_id", "received_at", "batch_id",
                  "available_at", "is_late"],
    "ledger": ["event_key", "payload_sha256", "outcome", "batch_id", "line_number"],
    "quarantine": ["event_key", "reason", "batch_id", "line_number"],
    "conflicts": ["meter_id", "interval_start", "revision", "accepted_kwh", "rejected_kwh", "batch_id"],
    "gold": ["building_id", "local_date", "accepted_intervals", "total_kwh", "spike_intervals", "coverage_pct",
             "completeness"],
}
GOLD_COLUMNS = DIGEST_COLUMNS["gold"]
FEATURE_COLUMNS = ["meter_id", "building_id", "prediction_at", "last_known_interval_start", "last_known_kwh",
                   "minutes_since_last_known", "avg_4_intervals_kwh", "readings_in_window", "window_complete",
                   "is_operating_hours", "hour_local", "weekday_local"]


class Test:
    def __init__(self, name: str, requirement: str):
        self.name, self.requirement, self.checks = name, requirement, []

    def check(self, description: str, expected, observed) -> bool:
        ok = rules.canonical(expected) == rules.canonical(observed) if not isinstance(expected, (list, dict)) \
            else expected == observed
        self.checks.append({"check": description, "expected": _show(expected), "observed": _show(observed),
                            "passed": bool(ok)})
        return ok

    def result(self) -> dict:
        return {"test": self.name, "requirement": self.requirement,
                "passed": all(c["passed"] for c in self.checks), "checks": self.checks}


def _show(value):
    if isinstance(value, list):
        return [_show(v) for v in value]
    if isinstance(value, dict):
        return {k: _show(v) for k, v in value.items()}
    return rules.canonical(value) if value is not None else None


def _gold(pipe: SparkPipeline) -> dict:
    return {(r["building_id"], r["local_date"].isoformat()): r for r in pipe.rows("gold")}


def _window(pipe: SparkPipeline, version: int | None = None) -> dict:
    return rules.window_summary(pipe.current_revisions(version), pipe.meters["T1"], WINDOW_START, 4)


def _key_value(pipe: SparkPipeline, key, version: int | None = None):
    for r in pipe.current_revisions(version):
        if (r.meter_id, r.interval_start) == key:
            return (r.revision, r.kwh)
    return None


def _digests(pipe: SparkPipeline) -> dict:
    return {name: pipe.digest(name, columns) for name, columns in DIGEST_COLUMNS.items()}


def _canon_rows(rows, columns):
    return sorted(tuple(rules.canonical(r[c]) for c in columns) for r in rows)


def run_acceptance(spark, root: str | Path, sample: Dataset, log=print) -> dict:
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    entries = sample.batches()
    first, b2, b3, b4 = (e.batch_id for e in entries)
    times = list(sample.prediction_times)

    # A full run, with a snapshot after every batch.
    log("full run on the test set ...")
    full = SparkPipeline(spark, root / "full_run", sample)
    snap = {}
    for entry in entries:
        report = full.process_batch(entry)
        snap[entry.batch_id] = {"report": report, "window": _window(full), "gold": _gold(full),
                                "features": full.feature_rows(times),
                                "quarantined": full.read("quarantine").count()}
    full_digests = _digests(full)
    tests = []

    # 0. The guide's reference example --------------------------------------
    t = Test("Reference example (guide, four-interval window, threshold 20 kWh)",
             "Before correction and late reading: 22 kWh, 50 %. Final: 50 kWh, 75 %, 1 spike, 1 quarantined.")
    t.check("total after test_batch_02 (kWh)", Decimal("22"), snap[b2]["window"]["total_kwh"])
    t.check("coverage after test_batch_02 (%)", Decimal("50"), snap[b2]["window"]["coverage_pct"])
    t.check("final total (kWh)", Decimal("50"), snap[b4]["window"]["total_kwh"])
    t.check("final coverage (%)", Decimal("75"), snap[b4]["window"]["coverage_pct"])
    t.check("final spike intervals (> 20 kWh)", 1, snap[b4]["window"]["spike_intervals"])
    t.check("quarantined records", 1, snap[b4]["quarantined"])
    tests.append(t.result())

    # 1. Replay the same batch ----------------------------------------------
    log("replay test ...")
    t = Test("Replay the same batch",
             "No new logical readings; total consumption and spike intervals do not change.")
    before_rows, before_window = full.read("current").count(), _window(full)
    before_bronze, before_digest = full.read("bronze_events").count(), full.digest("current", DIGEST_COLUMNS["current"])
    skipped = full.process_batch(entries[0])
    t.check(f"same batch id ({first}) again -> status", "SKIPPED_ALREADY_COMPLETED", skipped["status"])
    redelivery = BatchEntry(first + "_redelivery", entries[0].file, parse_utc("2026-06-08T07:00:00Z"), "redelivery")
    report = full.process_batch(redelivery)
    t.check("same file under a new batch id -> duplicate events", report["events_received"], report["duplicate_events"])
    t.check("new or corrected readings from the replay", 0, report["new_readings"] + report["corrected_readings"])
    t.check("logical readings in Silver", before_rows, full.read("current").count())
    t.check("window total (kWh)", before_window["total_kwh"], _window(full)["total_kwh"])
    t.check("window spike intervals", before_window["spike_intervals"], _window(full)["spike_intervals"])
    t.check("Silver current table unchanged (content hash)", before_digest,
            full.digest("current", DIGEST_COLUMNS["current"]))
    t.check("Bronze keeps the redelivered receipts (rows added)", 6, full.read("bronze_events").count() - before_bronze)
    tests.append(t.result())

    # 2. Resume a run --------------------------------------------------------
    log("resume test (crash after a completed batch, then resume) ...")
    t = Test("Resume a run", "Stop after a completed batch, resume from the checkpoint; results match a full run.")
    workspace = root / "resumed_run"
    first_process = SparkPipeline(spark, workspace, sample)
    first_process.process_batch(entries[0])
    first_process.process_batch(entries[1])
    crashed = False
    try:
        first_process.process_batch(entries[2], fail_after="silver_current")
    except SimulatedCrash:
        crashed = True
    t.check("third batch stopped half-way (simulated crash)", True, crashed)
    t.check("checkpoint after the crash", [first, b2], sorted(first_process.completed_batches()))
    del first_process
    resumed = SparkPipeline(spark, workspace, sample)            # a new process: only disk state remains
    statuses = [resumed.process_batch(e)["status"] for e in entries]
    t.check("statuses on resume", ["SKIPPED_ALREADY_COMPLETED", "SKIPPED_ALREADY_COMPLETED",
                                   "COMPLETED_AFTER_RESUME", "COMPLETED"], statuses)
    resumed_digests = _digests(resumed)
    for name in DIGEST_COLUMNS:
        t.check(f"{name} identical to the full run", full_digests[name], resumed_digests[name])
    tests.append(t.result())

    # 3. Correct a reading ---------------------------------------------------
    t = Test("Correct a reading", "The targeted key and its indicator change, an unaffected building does not; "
                                  "an older revision does not bring back the old value.")
    v_before, v_after = snap[b2]["report"]["current_version"], snap[b3]["report"]["current_version"]
    t.check(f"T1 07:15Z at Delta version {v_before} (revision, kWh)", (1, "12.000"),
            tuple(rules.canonical(x) if i else x for i, x in enumerate(_key_value(full, CORRECTED_KEY, v_before))))
    t.check(f"T1 07:15Z at Delta version {v_after} (revision, kWh)", (2, "16.000"),
            tuple(rules.canonical(x) if i else x for i, x in enumerate(_key_value(full, CORRECTED_KEY, v_after))))
    tb1, tb2 = ("TB1", "2026-06-07"), ("TB2", "2026-06-07")
    t.check("TB1 2026-06-07 total before -> after (kWh)", ("22.000", "26.000"),
            (rules.canonical(snap[b2]["gold"][tb1]["total_kwh"]), rules.canonical(snap[b3]["gold"][tb1]["total_kwh"])))
    t.check("TB2 2026-06-07 (unaffected building) unchanged",
            _canon_rows([snap[b2]["gold"][tb2]], GOLD_COLUMNS), _canon_rows([snap[b3]["gold"][tb2]], GOLD_COLUMNS))
    t.check("older revision 1 resent later -> outcome", 1, snap[b4]["report"]["duplicate_readings"])
    t.check("final value of T1 07:15Z (revision, kWh)", (2, "16.000"),
            tuple(rules.canonical(x) if i else x for i, x in enumerate(_key_value(full, CORRECTED_KEY))))
    tests.append(t.result())

    # 4. Late arrival ---------------------------------------------------------
    t = Test("Late arrival", "Coverage of the original interval improves; the reading is not counted on its "
                             "arrival day when that day is different.")
    late_entry = entries[3]
    t.check("late reading's interval local date", "2026-06-07", local_date(LATE_KEY[1]).isoformat())
    t.check("late batch arrival local date", "2026-06-08", local_date(late_entry.available_at).isoformat())
    t.check("TB1 2026-06-07 accepted intervals before -> after", (2, 3),
            (snap[b3]["gold"][tb1]["accepted_intervals"], snap[b4]["gold"][tb1]["accepted_intervals"]))
    t.check("TB1 2026-06-07 coverage % before -> after", ("2.080", "3.130"),
            (rules.canonical(snap[b3]["gold"][tb1]["coverage_pct"]), rules.canonical(snap[b4]["gold"][tb1]["coverage_pct"])))
    t.check("window coverage % before -> after", ("50.000", "75.000"),
            (rules.canonical(snap[b3]["window"]["coverage_pct"]), rules.canonical(snap[b4]["window"]["coverage_pct"])))
    t.check("TB1 2026-06-08 (arrival day) accepted intervals", 0, snap[b4]["gold"][("TB1", "2026-06-08")]["accepted_intervals"])
    t.check("late readings in the batch report", 1, snap[b4]["report"]["late_readings"])
    tests.append(t.result())

    # 5. Invalid record ------------------------------------------------------
    t = Test("Invalid record", "Appears in quarantine with a specific reason; counted in neither the total "
                               "nor the coverage.")
    quarantine = full.rows("quarantine")
    t.check("quarantine rows", 1, len(quarantine))
    t.check("reason", "NEGATIVE_KWH", quarantine[0]["reason"])
    t.check("batch_id", b2, quarantine[0]["batch_id"])
    t.check("raw value kept", "-4.0", quarantine[0]["kwh_raw"])
    t.check("invalid key absent from Silver current", None, _key_value(full, INVALID_KEY))
    t.check("window total excludes it (kWh)", Decimal("50"), _window(full)["total_kwh"])
    t.check("window accepted intervals exclude it", 3, _window(full)["accepted_intervals"])
    tests.append(t.result())

    # 6. No future leakage ---------------------------------------------------
    t = Test("No future leakage", "Recompute a historical feature row after a correction and a late reading: "
                                  "with the same prediction time the row stays the same.")
    cutoff = entries[2].available_at
    early_times = [x for x in times if x < cutoff]
    then_rows = [r for r in snap[b2]["features"] if r["prediction_at"] < cutoff]
    now_rows = full.feature_rows(early_times)
    t.check(f"rows for prediction times before {rules.canonical(cutoff)}", len(early_times) * 2, len(now_rows))
    t.check("identical after the correction and the late reading",
            _canon_rows(then_rows, FEATURE_COLUMNS), _canon_rows(now_rows, FEATURE_COLUMNS))
    final = {(r["meter_id"], rules.canonical(r["prediction_at"])): r for r in full.feature_rows(times)}
    t.check("T1 @ 08:25Z still sees revision 1 (12 kWh)", Decimal("12"), final[("T1", "2026-06-07T08:25:00Z")]["last_known_kwh"])
    t.check("T1 @ 08:40Z sees revision 2 (16 kWh)", Decimal("16"), final[("T1", "2026-06-07T08:40:00Z")]["last_known_kwh"])
    t.check("T1 @ 08:10Z window does not include the late 24 kWh", 2,
            final[("T1", "2026-06-07T08:10:00Z")]["readings_in_window"])
    tests.append(t.result())

    # Cross-check with the independent Python implementation ---------------
    t = Test("Spark matches the Python reference (test set)", "Gold and features are identical.")
    reference = ReferencePipeline(sample).run()
    t.check("Gold rows", _canon_rows(reference.gold(), GOLD_COLUMNS), _canon_rows(full.rows("gold"), GOLD_COLUMNS))
    t.check("feature rows", _canon_rows(reference.features(), FEATURE_COLUMNS),
            _canon_rows(full.feature_rows(times), FEATURE_COLUMNS))
    tests.append(t.result())

    passed = all(x["passed"] for x in tests)
    log(f"acceptance: {sum(x['passed'] for x in tests)}/{len(tests)} tests passed")
    return {"passed": passed, "dataset": "data/sample", "tests": tests}
