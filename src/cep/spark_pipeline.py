"""PySpark + Delta Lake pipeline: Bronze -> Silver -> Gold -> Features.

How one micro-batch is processed (``SparkPipeline.process_batch``)
-------------------------------------------------------------------
1. Skip it if the checkpoint says the batch is already complete (replay).
2. Bronze: append every line exactly as received, with batch_id, source file,
   file hash and the time the batch reached the pipeline (``available_at``).
   If Bronze already holds this batch but the checkpoint does not, an earlier
   attempt crashed: roll back its Silver rows first, then process again.
3. Silver: read what is already known for this batch's keys from Delta, apply
   the rules in ``rules.py``, then append ledger / quarantine / conflict /
   revision-history rows and MERGE the current table (highest revision wins;
   the MERGE condition also refuses to lower a revision).
4. Gold: recompute only the affected building/local-date rows and MERGE them.
5. Save the batch report, then mark the batch complete in the checkpoint.
   A batch is not complete until all of its results are saved.

All timestamps are UTC (``spark.sql.session.timeZone = UTC``). Local dates are
derived with ``from_utc_timestamp(..., 'Asia/Riyadh')``.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import datetime
from pathlib import Path

from . import rules
from .config import (INTERVAL, INTERVALS_PER_DAY, LOCAL_TZ_NAME, UTC, BatchEntry, Dataset, local_day_bounds,
                     parse_utc, spark_ts)

# Spark hands timestamps to Python in the process time zone. Keep it UTC.
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()

ISO = "yyyy-MM-dd'T'HH:mm:ss'Z'"
KEY_TS = "yyyy-MM-dd HH:mm:ss"

TABLES = {
    "bronze_events": "lakehouse/bronze/meter_events",
    "bronze_registry": "lakehouse/bronze/meter_registry",
    "bronze_schedule": "lakehouse/bronze/building_schedule",
    "dim_meter": "lakehouse/silver/dim_meter",
    "dim_schedule": "lakehouse/silver/dim_schedule",
    "ledger": "lakehouse/silver/event_ledger",
    "quarantine": "lakehouse/silver/quarantine",
    "conflicts": "lakehouse/silver/conflicts",
    "revisions": "lakehouse/silver/reading_revisions",
    "current": "lakehouse/silver/readings_current",
    "gold": "lakehouse/gold/building_energy_daily",
    "features": "lakehouse/features/energy_features",
    "labels": "lakehouse/features/energy_labels",
}


class SimulatedCrash(RuntimeError):
    """Raised on purpose by the resume test to stop a batch half-way."""


def start_spark(app_name: str = "campus-energy-pulse"):
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (SparkSession.builder.master("local[2]").appName(app_name)
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.default.parallelism", "2")
               .config("spark.databricks.delta.snapshotPartitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.driver.memory", "2g"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def _schemas() -> dict:
    from pyspark.sql.types import (BooleanType, DateType, DecimalType, IntegerType, StringType, StructField,
                                   StructType, TimestampType)

    def struct(*fields):
        return StructType([StructField(name, kind, nullable) for name, kind, nullable in fields])

    s, ts, i, b, kwh = StringType(), TimestampType(), IntegerType(), BooleanType(), DecimalType(10, 3)
    return {
        "bronze_events": struct(("raw_json", s, False), ("line_number", i, False), ("batch_id", s, False),
                                ("source_file", s, False), ("source_system", s, False), ("file_sha256", s, False),
                                ("available_at", ts, False), ("loaded_at", ts, False)),
        "bronze_registry": struct(("meter_id", s, True), ("building_id", s, True), ("building_name", s, True),
                                  ("building_type", s, True), ("high_kwh_threshold", s, True),
                                  ("batch_id", s, False), ("source_file", s, False), ("file_sha256", s, False),
                                  ("loaded_at", ts, False)),
        "bronze_schedule": struct(("building_id", s, True), ("weekday", s, True), ("open_local", s, True),
                                  ("close_local", s, True), ("batch_id", s, False), ("source_file", s, False),
                                  ("file_sha256", s, False), ("loaded_at", ts, False)),
        "dim_meter": struct(("meter_id", s, False), ("building_id", s, False), ("building_name", s, False),
                            ("building_type", s, False), ("high_kwh_threshold", kwh, False)),
        "dim_schedule": struct(("building_id", s, False), ("weekday", s, False), ("open_local", s, True),
                               ("close_local", s, True), ("is_closed", b, False)),
        "ledger": struct(("event_key", s, False), ("payload_sha256", s, False), ("outcome", s, False),
                         ("batch_id", s, False), ("available_at", ts, False), ("line_number", i, False)),
        "quarantine": struct(("event_key", s, False), ("meter_id", s, True), ("interval_start_raw", s, True),
                             ("kwh_raw", s, True), ("revision_raw", s, True), ("reason", s, False),
                             ("batch_id", s, False), ("available_at", ts, False), ("line_number", i, False),
                             ("raw_json", s, False)),
        "conflicts": struct(("meter_id", s, False), ("interval_start", ts, False), ("revision", i, False),
                            ("accepted_kwh", kwh, False), ("rejected_kwh", kwh, False),
                            ("accepted_event_id", s, False), ("rejected_event_id", s, False),
                            ("batch_id", s, False), ("available_at", ts, False)),
        "revisions": struct(("meter_id", s, False), ("interval_start", ts, False), ("revision", i, False),
                            ("kwh", kwh, False), ("event_id", s, False), ("received_at", ts, False),
                            ("batch_id", s, False), ("available_at", ts, False), ("is_late", b, False)),
        "current": struct(("meter_id", s, False), ("interval_start", ts, False), ("revision", i, False),
                          ("kwh", kwh, False), ("event_id", s, False), ("received_at", ts, False),
                          ("batch_id", s, False), ("available_at", ts, False), ("is_late", b, False)),
        "gold": struct(("building_id", s, False), ("building_name", s, False), ("local_date", DateType(), False),
                       ("expected_intervals", i, False), ("accepted_intervals", i, False),
                       ("missing_intervals", i, False), ("total_kwh", DecimalType(12, 3), True),
                       ("spike_intervals", i, False), ("high_kwh_threshold", kwh, False),
                       ("coverage_pct", DecimalType(5, 2), False), ("completeness", s, False),
                       ("total_is_partial", b, False), ("last_updated_batch", s, False)),
        "features": struct(("meter_id", s, False), ("building_id", s, False), ("prediction_at", ts, False),
                           ("last_known_interval_start", ts, True), ("last_known_kwh", kwh, True),
                           ("minutes_since_last_known", i, True), ("avg_4_intervals_kwh", DecimalType(12, 3), True),
                           ("readings_in_window", i, False), ("window_complete", b, False),
                           ("is_operating_hours", b, False), ("hour_local", i, False), ("weekday_local", s, False)),
        "labels": struct(("meter_id", s, False), ("prediction_at", ts, False),
                         ("target_next_hour_kwh", DecimalType(12, 3), True), ("target_intervals_known", i, False)),
        # helper (not stored)
        "spine": struct(("building_id", s, False), ("building_name", s, False), ("local_date", DateType(), False),
                        ("expected_intervals", i, False), ("high_kwh_threshold", kwh, False)),
        "grid": struct(("meter_id", s, False), ("building_id", s, False), ("prediction_at", ts, False),
                       ("window_start", ts, False), ("window_end", ts, False), ("lookback_start", ts, False),
                       ("label_end", ts, False), ("is_operating_hours", b, False), ("hour_local", i, False),
                       ("weekday_local", s, False)),
    }


GOLD_SQL = f"""
WITH cur AS (
  SELECT m.building_id,
         c.interval_start,
         c.kwh,
         m.high_kwh_threshold,
         to_date(from_utc_timestamp(c.interval_start, '{LOCAL_TZ_NAME}')) AS local_date
  FROM cep_current c
  JOIN cep_dim_meter m ON c.meter_id = m.meter_id
),
agg AS (
  SELECT building_id,
         local_date,
         COUNT(DISTINCT interval_start) AS accepted_intervals,
         SUM(kwh) AS total_kwh,
         SUM(CASE WHEN kwh > high_kwh_threshold THEN 1 ELSE 0 END) AS spike_intervals
  FROM cur
  GROUP BY building_id, local_date
)
SELECT s.building_id,
       s.building_name,
       s.local_date,
       CAST(s.expected_intervals AS INT) AS expected_intervals,
       CAST(COALESCE(a.accepted_intervals, 0) AS INT) AS accepted_intervals,
       CAST(s.expected_intervals - COALESCE(a.accepted_intervals, 0) AS INT) AS missing_intervals,
       CAST(a.total_kwh AS DECIMAL(12,3)) AS total_kwh,
       CAST(COALESCE(a.spike_intervals, 0) AS INT) AS spike_intervals,
       s.high_kwh_threshold,
       CAST(ROUND(COALESCE(a.accepted_intervals, 0) * 100.0 / s.expected_intervals, 2) AS DECIMAL(5,2)) AS coverage_pct,
       CASE WHEN COALESCE(a.accepted_intervals, 0) = 0 THEN 'NO_DATA'
            WHEN a.accepted_intervals < s.expected_intervals THEN 'PARTIAL'
            ELSE 'COMPLETE' END AS completeness,
       (COALESCE(a.accepted_intervals, 0) < s.expected_intervals) AS total_is_partial
FROM cep_spine s
LEFT JOIN agg a
  ON a.building_id = s.building_id AND a.local_date = s.local_date
"""

# Only revisions that (1) belong to an interval that had ended and (2) had
# reached the pipeline at prediction time are visible to a feature row.
FEATURES_SQL = """
WITH visible AS (
  SELECT g.meter_id, g.prediction_at, g.window_start, r.interval_start, r.kwh,
         ROW_NUMBER() OVER (PARTITION BY g.meter_id, g.prediction_at, r.interval_start
                            ORDER BY r.revision DESC) AS revision_rank
  FROM cep_grid g
  JOIN cep_revisions r
    ON r.meter_id = g.meter_id
   AND r.available_at <= g.prediction_at
   AND r.interval_start < g.window_end
   AND r.interval_start >= g.lookback_start
),
known AS (
  SELECT * FROM visible WHERE revision_rank = 1
),
last_known AS (
  SELECT meter_id, prediction_at, interval_start AS last_known_interval_start, kwh AS last_known_kwh
  FROM (
    SELECT k.*, ROW_NUMBER() OVER (PARTITION BY meter_id, prediction_at ORDER BY interval_start DESC) AS recency
    FROM known k
  ) ranked
  WHERE recency = 1
),
window_stats AS (
  SELECT meter_id, prediction_at, AVG(kwh) AS avg_kwh, COUNT(*) AS readings
  FROM known
  WHERE interval_start >= window_start
  GROUP BY meter_id, prediction_at
)
SELECT g.meter_id,
       g.building_id,
       g.prediction_at,
       l.last_known_interval_start,
       CAST(l.last_known_kwh AS DECIMAL(10,3)) AS last_known_kwh,
       CAST((unix_timestamp(g.prediction_at) - unix_timestamp(l.last_known_interval_start)) DIV 60 - 15 AS INT)
         AS minutes_since_last_known,
       CAST(w.avg_kwh AS DECIMAL(12,3)) AS avg_4_intervals_kwh,
       CAST(COALESCE(w.readings, 0) AS INT) AS readings_in_window,
       (COALESCE(w.readings, 0) = 4) AS window_complete,
       g.is_operating_hours,
       g.hour_local,
       g.weekday_local
FROM cep_grid g
LEFT JOIN last_known l ON l.meter_id = g.meter_id AND l.prediction_at = g.prediction_at
LEFT JOIN window_stats w ON w.meter_id = g.meter_id AND w.prediction_at = g.prediction_at
"""

# The optional target is computed separately from the final current values and
# is never joined back into the feature query above.
LABELS_SQL = """
SELECT g.meter_id,
       g.prediction_at,
       CAST(SUM(c.kwh) AS DECIMAL(12,3)) AS target_next_hour_kwh,
       CAST(COUNT(c.interval_start) AS INT) AS target_intervals_known
FROM cep_grid g
LEFT JOIN cep_current c
  ON c.meter_id = g.meter_id
 AND c.interval_start >= g.window_end
 AND c.interval_start < g.label_end
GROUP BY g.meter_id, g.prediction_at
"""


def _atomic_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, sort_keys=True, default=str) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _utc(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


class SparkPipeline:
    """One workspace = one lakehouse + its checkpoint and reports."""

    def __init__(self, spark, workspace: str | Path, dataset: Dataset):
        self.spark = spark
        self.workspace = Path(workspace)
        self.dataset = dataset
        self.schemas = _schemas()
        self.meters = rules.load_registry(dataset.registry_path)
        self.schedule = rules.load_schedule(dataset.schedule_path, {m.building_id for m in self.meters.values()})
        self.by_building = {m.building_id: m for m in self.meters.values()}
        self.checkpoint_path = self.workspace / "checkpoints" / "completed_batches.json"
        self.reports_path = self.workspace / "reports" / "batch_reports.json"
        self.workspace.mkdir(parents=True, exist_ok=True)
        self._ensure_tables()
        self._load_reference_files()

    # --------------------------------------------------------- table helpers
    def path(self, name: str) -> str:
        return str(self.workspace / TABLES[name])

    def read(self, name: str, version: int | None = None):
        reader = self.spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", int(version))
        return reader.load(self.path(name))

    def table(self, name: str):
        from delta.tables import DeltaTable
        return DeltaTable.forPath(self.spark, self.path(name))

    def version(self, name: str) -> int:
        return int(self.table(name).history(1).select("version").first()[0])

    def _frame(self, name: str, rows: list[tuple]):
        return self.spark.createDataFrame(rows, self.schemas[name])

    def _append(self, name: str, rows: list[tuple]) -> None:
        if rows:
            self._frame(name, rows).write.format("delta").mode("append").save(self.path(name))

    def _ensure_tables(self) -> None:
        from delta.tables import DeltaTable
        created = []
        for name in TABLES:
            location = self.path(name)
            if DeltaTable.isDeltaTable(self.spark, location):
                continue
            if Path(location).exists() and any(Path(location).iterdir()):
                raise RuntimeError(f"{location} exists but is not a Delta table; nothing was overwritten")
            self._frame(name, []).write.format("delta").mode("errorifexists").save(location)
            created.append(name)
        if "bronze_events" in created and self.completed_batches():
            raise RuntimeError("The checkpoint lists completed batches but the Bronze table is new. Restore the "
                               "lakehouse or start a clean workspace; nothing will be skipped silently.")

    # ------------------------------------------------- Bronze reference files
    def _load_reference_files(self) -> None:
        """Reference files are loaded in batch, once, with their own metadata."""
        from pyspark.sql import functions as F
        if self.read("bronze_registry").where(F.col("batch_id") == "reference_v1").limit(1).count():
            return
        import csv
        now = datetime.now(UTC)
        for name, source in (("bronze_registry", self.dataset.registry_path),
                             ("bronze_schedule", self.dataset.schedule_path)):
            sha = hashlib.sha256(source.read_bytes()).hexdigest()
            with source.open(encoding="utf-8", newline="") as handle:
                rows = [tuple(row.values()) + ("reference_v1", source.name, sha, now) for row in csv.DictReader(handle)]
            self._append(name, rows)
        self._frame("dim_meter", [(m.meter_id, m.building_id, m.building_name, m.building_type,
                                   m.high_kwh_threshold) for m in self.meters.values()]) \
            .write.format("delta").mode("overwrite").save(self.path("dim_meter"))
        self._frame("dim_schedule", [(d.building_id, d.weekday, d.open_local, d.close_local, d.is_closed)
                                     for d in self.schedule.values()]) \
            .write.format("delta").mode("overwrite").save(self.path("dim_schedule"))
        if self.read("gold").limit(1).count() == 0:      # one NO_DATA row per building and local date
            rows = [rules.gold_row(m, day, [], "initial") for m in self.meters.values()
                    for day in self.dataset.local_dates]
            self._append("gold", [tuple(r[f.name] for f in self.schemas["gold"].fields) for r in rows])

    # -------------------------------------------------------- checkpointing
    def completed_batches(self) -> dict:
        if not self.checkpoint_path.exists():
            return {}
        return json.loads(self.checkpoint_path.read_text(encoding="utf-8"))

    def _mark_completed(self, entry: BatchEntry, sha: str) -> None:
        completed = self.completed_batches()
        completed[entry.batch_id] = {"file": entry.file, "file_sha256": sha,
                                     "available_at": entry.available_at.strftime("%Y-%m-%dT%H:%M:%SZ"),
                                     "completed_at_wallclock": datetime.now(UTC).isoformat()}
        _atomic_json(self.checkpoint_path, completed)

    def reports(self) -> dict:
        if not self.reports_path.exists():
            return {}
        return json.loads(self.reports_path.read_text(encoding="utf-8"))

    def _save_report(self, report: dict) -> None:
        reports = self.reports()
        reports[report["batch_id"]] = report
        _atomic_json(self.reports_path, reports)

    # ------------------------------------------------------------ Silver I/O
    @staticmethod
    def _key_text(meter_id: str, interval_start: datetime) -> str:
        return f"{meter_id}|{spark_ts(interval_start)}"

    def _business_keys(self, lines: list[str]) -> set:
        keys = set()
        for line in lines:
            check = rules.validate_line(line, set(self.meters))
            if check.event is not None:
                keys.add(check.event.key)
        return keys

    def _state_view(self, lines: list[str]) -> rules.SilverState:
        """Load only what the rules need: ledger entries and revisions for this batch's keys."""
        from pyspark.sql import functions as F
        state = rules.SilverState()
        event_keys = sorted({rules.event_key_of(rules.validate_line(l, set(self.meters)).fields, l) for l in lines})
        if event_keys:
            for row in (self.read("ledger").where(F.col("event_key").isin(event_keys))
                        .select("event_key", "payload_sha256").collect()):
                state.ledger[row.event_key] = row.payload_sha256
        keys = sorted(self._key_text(m, t) for m, t in self._business_keys(lines))
        if keys:
            frame = (self.read("revisions")
                     .where(F.concat_ws("|", "meter_id", F.date_format("interval_start", KEY_TS)).isin(keys))
                     .select("meter_id", F.date_format("interval_start", ISO).alias("interval_start"), "revision",
                             "kwh", "event_id", F.date_format("received_at", ISO).alias("received_at"),
                             "batch_id", F.date_format("available_at", ISO).alias("available_at"), "is_late"))
            for row in frame.collect():
                state.add(rules.Revision(row.meter_id, parse_utc(row.interval_start), int(row.revision), row.kwh,
                                         row.event_id, parse_utc(row.received_at), row.batch_id,
                                         parse_utc(row.available_at), bool(row.is_late)))
        return state

    @staticmethod
    def _revision_tuple(r: rules.Revision) -> tuple:
        return (r.meter_id, r.interval_start, r.revision, r.kwh, r.event_id, r.received_at, r.batch_id,
                r.available_at, r.is_late)

    def _merge_current(self, revisions: list[rules.Revision], *, rollback: bool = False) -> None:
        if not revisions:
            return
        source = self._frame("current", [self._revision_tuple(r) for r in revisions])
        merge = self.table("current").alias("t").merge(
            source.alias("s"), "t.meter_id = s.meter_id AND t.interval_start = s.interval_start")
        # Normal processing may only raise a revision. Rolling back a crashed
        # attempt is the one case that may restore a lower revision.
        merge = merge.whenMatchedUpdateAll() if rollback else merge.whenMatchedUpdateAll(condition="s.revision > t.revision")
        merge.whenNotMatchedInsertAll().execute()

    def _rollback_partial(self, batch_id: str, lines: list[str]) -> set:
        """Undo the Silver rows of an attempt that crashed before its checkpoint."""
        from pyspark.sql import functions as F
        for name in ("ledger", "quarantine", "conflicts", "revisions"):
            self.table(name).delete(F.col("batch_id") == batch_id)
        keys = self._business_keys(lines)
        state = self._state_view(lines)
        self._merge_current([state.current(k) for k in keys if state.current(k)], rollback=True)
        missing = sorted(self._key_text(m, t) for m, t in keys if state.current((m, t)) is None)
        if missing:
            self.table("current").delete(
                F.concat_ws("|", "meter_id", F.date_format("interval_start", KEY_TS)).isin(missing))
        return keys

    # ------------------------------------------------------------------ Gold
    def _refresh_gold(self, building_days: set, batch_id: str) -> None:
        from pyspark.sql import functions as F
        if not building_days:
            return
        spine = [(b, self.by_building[b].building_name, day, INTERVALS_PER_DAY, self.by_building[b].high_kwh_threshold)
                 for b, day in sorted(building_days)]
        self._frame("spine", spine).createOrReplaceTempView("cep_spine")
        self.read("current").createOrReplaceTempView("cep_current")
        self.read("dim_meter").createOrReplaceTempView("cep_dim_meter")
        source = self.spark.sql(GOLD_SQL).withColumn("last_updated_batch", F.lit(batch_id))
        (self.table("gold").alias("t")
         .merge(source.alias("s"), "t.building_id = s.building_id AND t.local_date = s.local_date")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())

    # ----------------------------------------------------------- one batch
    def process_batch(self, entry: BatchEntry, fail_after: str | None = None) -> dict:
        from pyspark.sql import functions as F
        started = time.perf_counter()
        source = self.dataset.folder / entry.file
        raw = source.read_bytes()
        sha = hashlib.sha256(raw).hexdigest()
        lines = raw.decode("utf-8").splitlines()

        completed = self.completed_batches()
        if entry.batch_id in completed:
            if completed[entry.batch_id]["file_sha256"] != sha:
                raise ValueError(f"{entry.batch_id} was completed with different content; use a new batch id")
            return {"batch_id": entry.batch_id, "status": "SKIPPED_ALREADY_COMPLETED", "events_received": len(lines)}

        status, rolled_back = "COMPLETED", set()
        in_bronze = self.read("bronze_events").where(F.col("batch_id") == entry.batch_id).count()
        if in_bronze:
            if in_bronze != len(lines):
                raise RuntimeError(f"Bronze holds {in_bronze} rows for {entry.batch_id}, the file has {len(lines)}")
            rolled_back = self._rollback_partial(entry.batch_id, lines)
            status = "COMPLETED_AFTER_RESUME"
        else:
            now = datetime.now(UTC)
            self._append("bronze_events", [(line, number, entry.batch_id, entry.file, "simulated_meter_stream", sha,
                                            entry.available_at, now) for number, line in enumerate(lines, start=1)])

        state = self._state_view(lines)
        result = rules.classify_batch(lines, entry.batch_id, entry.available_at, set(self.meters), state)
        fields = {name: [f.name for f in self.schemas[name].fields] for name in ("ledger", "quarantine", "conflicts")}
        for name, rows in (("ledger", result.ledger_rows), ("quarantine", result.quarantine_rows),
                           ("conflicts", result.conflict_rows)):
            self._append(name, [tuple(row[c] for c in fields[name]) for row in rows])
        self._append("revisions", [self._revision_tuple(r) for r in result.new_revisions])
        if fail_after == "silver_history":
            raise SimulatedCrash("stopped after writing the revision history")
        self._merge_current([state.current(k) for k in sorted(result.changed_keys)])
        if fail_after == "silver_current":
            raise SimulatedCrash("stopped after updating the current table")
        affected = rules.affected_building_days(result.changed_keys | rolled_back, self.meters)
        self._refresh_gold(affected, entry.batch_id)
        if fail_after == "gold":
            raise SimulatedCrash("stopped after updating Gold, before the checkpoint")

        report = rules.batch_report(result, self.meters, entry.file)
        report.update(status=status, kind=entry.kind,
                      bronze_rows_after=self.read("bronze_events").count(),
                      current_version=self.version("current"), gold_version=self.version("gold"),
                      seconds=round(time.perf_counter() - started, 2))
        self._save_report(report)
        self._mark_completed(entry, sha)
        return report

    def run(self, entries=None, until: str | None = None, progress=None) -> list[dict]:
        reports = []
        for entry in (entries or self.dataset.batches()):
            report = self.process_batch(entry)
            reports.append(report)
            if progress:
                progress(report)
            if entry.batch_id == until:
                break
        return reports

    # ------------------------------------------------------------ features
    def _grid_view(self, prediction_times=None) -> None:
        grid = rules.prediction_grid(self.meters, self.schedule, prediction_times or self.dataset.prediction_times)
        rows = [(g["meter_id"], g["building_id"], g["prediction_at"], g["window_start"], g["window_end"],
                 g["lookback_start"], g["window_end"] + 4 * INTERVAL, g["is_operating_hours"], g["hour_local"],
                 g["weekday_local"]) for g in grid]
        self._frame("grid", rows).createOrReplaceTempView("cep_grid")

    def features_frame(self, prediction_times=None):
        self._grid_view(prediction_times)
        self.read("revisions").createOrReplaceTempView("cep_revisions")
        return self.spark.sql(FEATURES_SQL)

    def build_features(self, prediction_times=None) -> int:
        frame = self.features_frame(prediction_times)
        frame.write.format("delta").mode("overwrite").save(self.path("features"))
        self._grid_view(prediction_times)
        self.read("current").createOrReplaceTempView("cep_current")
        self.spark.sql(LABELS_SQL).write.format("delta").mode("overwrite").save(self.path("labels"))
        return self.read("features").count()

    # ------------------------------------------------------- Python views
    def rows(self, name: str, version: int | None = None, where=None) -> list[dict]:
        frame = self.read(name, version)
        if where is not None:
            frame = frame.where(where)
        return [{k: _utc(v) if isinstance(v, datetime) else v for k, v in row.asDict().items()}
                for row in frame.collect()]

    def current_revisions(self, version: int | None = None) -> list[rules.Revision]:
        return [rules.Revision(r["meter_id"], r["interval_start"], r["revision"], r["kwh"], r["event_id"],
                               r["received_at"], r["batch_id"], r["available_at"], r["is_late"])
                for r in self.rows("current", version)]

    def feature_rows(self, prediction_times=None) -> list[dict]:
        return [{k: _utc(v) if isinstance(v, datetime) else v for k, v in row.asDict().items()}
                for row in self.features_frame(prediction_times).collect()]

    def digest(self, name: str, columns: list[str]) -> str:
        return rules.rows_digest(self.rows(name), columns)

    def local_day_readings(self, meter_id: str, day) -> list[dict]:
        from pyspark.sql import functions as F
        start, end = local_day_bounds(day)
        return sorted(self.rows("current", where=(F.col("meter_id") == meter_id)
                                & (F.col("interval_start") >= F.lit(spark_ts(start)).cast("timestamp"))
                                & (F.col("interval_start") < F.lit(spark_ts(end)).cast("timestamp"))),
                      key=lambda r: r["interval_start"])
