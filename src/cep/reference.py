"""Pure-Python implementation of the whole pipeline.

It uses the same rules as the Spark pipeline (``rules.py``) and keeps state in
memory. It exists for two reasons:

1. the unit tests run in seconds without Java or Spark, and
2. the notebook compares Spark's Gold and feature tables against it, so a
   Spark bug cannot silently change a number.
"""
from __future__ import annotations

from pathlib import Path

from .config import Dataset
from .rules import (BatchResult, SilverState, batch_report, classify_batch, feature_table, gold_table,
                    label_table, load_registry, load_schedule, prediction_grid)


class ReferencePipeline:
    def __init__(self, dataset: Dataset):
        self.dataset = dataset
        self.meters = load_registry(dataset.registry_path)
        self.schedule = load_schedule(dataset.schedule_path, {m.building_id for m in self.meters.values()})
        self.state = SilverState()
        self.completed: dict[str, str] = {}
        self.reports: dict[str, dict] = {}
        self.results: dict[str, BatchResult] = {}
        self.quarantine: list[dict] = []
        self.conflicts: list[dict] = []

    def process(self, batch_id: str, file: str | Path | None = None, available_at=None) -> dict:
        entry = self.dataset.batch(batch_id) if file is None else None
        path = self.dataset.folder / (entry.file if entry else file)
        available_at = entry.available_at if entry else available_at
        if batch_id in self.completed:
            return {"batch_id": batch_id, "status": "SKIPPED_ALREADY_COMPLETED"}
        lines = path.read_text(encoding="utf-8").splitlines()
        result = classify_batch(lines, batch_id, available_at, set(self.meters), self.state)
        self.quarantine.extend(result.quarantine_rows)
        self.conflicts.extend(result.conflict_rows)
        report = batch_report(result, self.meters, str(path.relative_to(self.dataset.folder)))
        report["status"] = "COMPLETED"
        self.results[batch_id] = result
        self.reports[batch_id] = report
        self.completed[batch_id] = available_at.isoformat()
        return report

    def run(self, until: str | None = None) -> "ReferencePipeline":
        for entry in self.dataset.batches():
            self.process(entry.batch_id)
            if entry.batch_id == until:
                break
        return self

    # -------------------------------------------------------- outputs
    def gold(self) -> list[dict]:
        return gold_table(self.state.current_rows(), self.meters, self.dataset.local_dates)

    def grid(self, prediction_times=None) -> list[dict]:
        return prediction_grid(self.meters, self.schedule, prediction_times or self.dataset.prediction_times)

    def features(self, prediction_times=None) -> list[dict]:
        return feature_table(self.grid(prediction_times), self.state.all_revisions())

    def labels(self, prediction_times=None) -> list[dict]:
        return label_table(self.grid(prediction_times), self.state.current_rows())
