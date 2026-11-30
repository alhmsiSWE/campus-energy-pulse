"""Evidence helpers: CSV samples, before/after, trace, chart and run manifest."""
from __future__ import annotations

import csv
import hashlib
import json
import platform
import subprocess
import sys
from datetime import date, datetime
from pathlib import Path

from . import rules
from .config import INTERVAL, LOCAL_TZ, UTC, local_date, local_day_bounds


def write_json(path: Path, data) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(_plain(data), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return path


def _plain(value):
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_plain(v) for v in value]
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return rules.canonical(value)


def write_csv(path: Path, rows: list[dict], columns: list[str]) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(columns)
        for row in rows:
            writer.writerow(["" if row.get(c) is None else rules.canonical(row[c]) for c in columns])
    return path


def acceptance_markdown(result: dict) -> str:
    lines = ["# Acceptance test results", "",
             f"Dataset: `{result['dataset']}` · overall: **{'PASSED' if result['passed'] else 'FAILED'}**", ""]
    for test in result["tests"]:
        lines += [f"## {'✅' if test['passed'] else '❌'} {test['test']}", "", f"_{test['requirement']}_", "",
                  "| Check | Expected | Observed | Result |", "|---|---|---|---|"]
        for c in test["checks"]:
            lines.append(f"| {c['check']} | `{c['expected']}` | `{c['observed']}` | {'pass' if c['passed'] else 'FAIL'} |")
        lines.append("")
    return "\n".join(lines)


# ------------------------------------------------------------ cross-check
def compare_with_reference(pipe, reference) -> dict:
    from .acceptance import FEATURE_COLUMNS, GOLD_COLUMNS
    spark_gold = sorted(tuple(rules.canonical(r[c]) for c in GOLD_COLUMNS) for r in pipe.rows("gold"))
    ref_gold = sorted(tuple(rules.canonical(r[c]) for c in GOLD_COLUMNS) for r in reference.gold())
    spark_features = sorted(tuple(rules.canonical(r[c]) for c in FEATURE_COLUMNS) for r in pipe.rows("features"))
    ref_features = sorted(tuple(rules.canonical(r[c]) for c in FEATURE_COLUMNS) for r in reference.features())
    spark_reports = pipe.reports()
    counters = ["events_received", "duplicate_events", "duplicate_readings", "rejected_quarantined",
                "conflicts_logged", "new_readings", "corrected_readings", "stale_revisions_ignored", "late_readings"]
    report_mismatch = [b for b, r in reference.reports.items()
                       if any(r[c] != spark_reports.get(b, {}).get(c) for c in counters)]
    return {"gold_rows": len(spark_gold), "gold_identical": spark_gold == ref_gold,
            "feature_rows": len(spark_features), "features_identical": spark_features == ref_features,
            "batch_reports_identical": not report_mismatch, "batches_with_different_counts": report_mismatch,
            "gold_differences": sorted(set(spark_gold) ^ set(ref_gold))[:10],
            "feature_differences": sorted(set(spark_features) ^ set(ref_features))[:10]}


# ------------------------------------------------------- before / after
def _previous_report(pipe, batch_id: str) -> dict:
    ordered = sorted(pipe.reports().values(), key=lambda r: (r["available_at"], r["batch_id"]))
    index = [r["batch_id"] for r in ordered].index(batch_id)
    return ordered[index - 1]


def correction_before_after(pipe, batch_id: str) -> dict:
    """Two Delta versions of Silver current and Gold, around one correction batch."""
    after, before = pipe.reports()[batch_id], _previous_report(pipe, batch_id)
    revisions = [r for r in pipe.rows("revisions") if r["batch_id"] == batch_id]
    keys = sorted({(r["meter_id"], r["interval_start"]) for r in revisions})

    def values(version):
        by_key = {(r["meter_id"], r["interval_start"]): r for r in pipe.rows("current", version)}
        return {f"{m} {rules.canonical(t)}": (None if (m, t) not in by_key else
                                              {"revision": by_key[(m, t)]["revision"], "kwh": by_key[(m, t)]["kwh"],
                                               "batch_id": by_key[(m, t)]["batch_id"]}) for m, t in keys}

    def gold(version):
        return {f"{r['building_id']} {r['local_date']}": {c: r[c] for c in ("total_kwh", "spike_intervals",
                                                                           "accepted_intervals", "completeness")}
                for r in pipe.rows("gold", version)}

    gold_before, gold_after = gold(before["gold_version"]), gold(after["gold_version"])
    changed = sorted(k for k in gold_after if gold_before.get(k) != gold_after[k])
    return {"batch_id": batch_id,
            "silver_current_version_before": before["current_version"],
            "silver_current_version_after": after["current_version"],
            "gold_version_before": before["gold_version"], "gold_version_after": after["gold_version"],
            "readings_before": values(before["current_version"]),
            "readings_after": values(after["current_version"]),
            "gold_rows_changed": {k: {"before": gold_before.get(k), "after": gold_after[k]} for k in changed},
            "gold_rows_unchanged": len(gold_after) - len(changed),
            "batch_report": after}


def late_arrival_evidence(pipe, batch_id: str) -> dict:
    after, before = pipe.reports()[batch_id], _previous_report(pipe, batch_id)
    arrived = [r for r in pipe.rows("revisions") if r["batch_id"] == batch_id]
    days = sorted({(pipe.meters[r["meter_id"]].building_id, local_date(r["interval_start"])) for r in arrived})

    def gold(version):
        return {(r["building_id"], r["local_date"]): r for r in pipe.rows("gold", version)}

    g_before, g_after = gold(before["gold_version"]), gold(after["gold_version"])
    arrival_day = local_date(pipe.dataset.batch(batch_id).available_at)
    return {"batch_id": batch_id, "readings": len(arrived),
            "interval_local_dates": sorted({d.isoformat() for _, d in days}),
            "arrival_local_date": arrival_day.isoformat(),
            "coverage": {f"{b} {d}": {"before": {"accepted": g_before[(b, d)]["accepted_intervals"],
                                                 "coverage_pct": g_before[(b, d)]["coverage_pct"],
                                                 "total_kwh": g_before[(b, d)]["total_kwh"]},
                                      "after": {"accepted": g_after[(b, d)]["accepted_intervals"],
                                                "coverage_pct": g_after[(b, d)]["coverage_pct"],
                                                "total_kwh": g_after[(b, d)]["total_kwh"]}} for b, d in days},
            "arrival_day_rows_unchanged": {f"{b} {arrival_day}": g_before.get((b, arrival_day)) == g_after.get((b, arrival_day))
                                           for b in sorted({b for b, _ in days})}}


# ------------------------------------------------------------------ trace
def trace_indicator(pipe, building_id: str, day: date) -> dict:
    """Gold row -> Silver current readings -> revision history -> Bronze line."""
    from pyspark.sql import functions as F
    gold = [r for r in pipe.rows("gold") if r["building_id"] == building_id and r["local_date"] == day][0]
    meter = next(m for m in pipe.meters.values() if m.building_id == building_id)
    readings = pipe.local_day_readings(meter.meter_id, day)
    spikes = [r for r in readings if r["kwh"] > meter.high_kwh_threshold]
    chosen = spikes[0] if spikes else readings[0]
    history = sorted((r for r in pipe.rows("revisions", where=(F.col("meter_id") == meter.meter_id))
                      if r["interval_start"] == chosen["interval_start"]), key=lambda r: r["revision"])
    bronze = []
    for revision in history:
        for row in pipe.rows("bronze_events", where=(F.col("batch_id") == revision["batch_id"])
                             & F.col("raw_json").contains(revision["event_id"])):
            bronze.append({"batch_id": row["batch_id"], "source_file": row["source_file"],
                           "line_number": row["line_number"], "available_at": row["available_at"],
                           "file_sha256": row["file_sha256"], "raw_json": row["raw_json"]})
    return {
        "1_gold_indicator": {k: gold[k] for k in ("building_id", "building_name", "local_date", "total_kwh",
                                                  "spike_intervals", "accepted_intervals", "coverage_pct",
                                                  "completeness", "high_kwh_threshold", "last_updated_batch")},
        "2_silver_readings_that_day": {"rows": len(readings),
                                       "sum_kwh": sum((r["kwh"] for r in readings), start=type(readings[0]["kwh"])(0))
                                       if readings else None,
                                       "spike_intervals": [rules.canonical(r["interval_start"]) for r in spikes]},
        "3_traced_reading_current": {k: chosen[k] for k in ("meter_id", "interval_start", "revision", "kwh",
                                                            "event_id", "batch_id", "available_at")},
        "4_revision_history": [{k: r[k] for k in ("revision", "kwh", "event_id", "batch_id", "available_at",
                                                  "is_late")} for r in history],
        "5_bronze_rows": bronze,
    }


# ------------------------------------------------------------------ chart
def energy_chart(pipe, day: date, meter_ids: list[str], path: Path, title: str | None = None) -> Path:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    start, _ = local_day_bounds(day)
    slots = [start + i * INTERVAL for i in range(96)]
    hours = [(s.astimezone(LOCAL_TZ) - start.astimezone(LOCAL_TZ)).total_seconds() / 3600 for s in slots]
    fig, ax = plt.subplots(figsize=(11, 4.8))
    for meter_id in meter_ids:
        meter = pipe.meters[meter_id]
        known = {r["interval_start"]: float(r["kwh"]) for r in pipe.local_day_readings(meter_id, day)}
        values = [known.get(s, float("nan")) for s in slots]
        line, = ax.plot(hours, values, marker=".", markersize=3, linewidth=1.4,
                        label=f"{meter.building_name} ({len(known)}/96 intervals)")
        ax.axhline(float(meter.high_kwh_threshold), color=line.get_color(), linestyle="--", linewidth=0.9,
                   label=f"{meter.building_name} spike threshold {meter.high_kwh_threshold} kWh")
        for s, h in zip(slots, hours):
            if s not in known:
                ax.axvspan(h, h + 0.25, color=line.get_color(), alpha=0.12, linewidth=0)
        for s, h, v in zip(slots, hours, values):
            if v == v and v > float(meter.high_kwh_threshold):
                ax.scatter([h], [v], s=60, facecolors="none", edgecolors="red", zorder=5)
    ax.set_xlim(0, 24)
    ax.set_xticks(range(0, 25, 2))
    ax.set_xlabel(f"Local time on {day.isoformat()} (Asia/Riyadh)")
    ax.set_ylabel("kWh per 15-minute interval")
    ax.set_title(title or f"Energy per interval on {day.isoformat()} — shaded = missing intervals (not zero)")
    ax.grid(alpha=0.3)
    ax.legend(fontsize=8, loc="upper left")
    fig.tight_layout()
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=130)
    plt.close(fig)
    return path


# ---------------------------------------------------------- run manifest
def _git(root: Path, *args) -> str | None:
    try:
        return subprocess.run(["git", *args], cwd=root, capture_output=True, text=True, check=True).stdout.strip()
    except Exception:
        return None


def folder_sha256(folder: Path) -> str:
    digest = hashlib.sha256()
    for path in sorted(p for p in Path(folder).rglob("*") if p.is_file() and p.name != "expected.json"):
        digest.update(path.relative_to(folder).as_posix().encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()


def run_manifest(root: Path, spark, datasets: dict, extra: dict | None = None) -> dict:
    from importlib.metadata import PackageNotFoundError, version

    def pkg(name):
        try:
            return version(name)
        except PackageNotFoundError:
            return None

    return {"project": "campus-energy-pulse", "run_at_utc": datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "git_commit": _git(root, "rev-parse", "HEAD"), "git_dirty": bool(_git(root, "status", "--porcelain")),
            "python": sys.version.split()[0], "platform": platform.platform(), "spark": spark.version,
            "packages": {p: pkg(p) for p in ("pyspark", "delta-spark", "matplotlib", "pytest")},
            "datasets": {name: {"folder": str(ds.folder), "sha256": folder_sha256(ds.folder),
                                "batches": len(ds.batches()), "local_dates": [d.isoformat() for d in ds.local_dates]}
                         for name, ds in datasets.items()},
            **(extra or {})}
