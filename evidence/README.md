# Evidence

This folder is filled by running `notebooks/Campus_Energy_Pulse.ipynb` end to end. Every file is an output of that
actual run (simulated data only, no secrets). `run_manifest.json` records the code commit, package versions and dataset
hashes that produced it.

| File | Shows |
|---|---|
| `acceptance_results.md` / `.json` | The six acceptance tests + the guide's example, with expected vs observed values |
| `batch_reports.json`, `batch_reports_summary.csv` | Quality report for every batch (received, duplicates, rejected, new/corrected, late) |
| `gold_building_energy_daily.csv` | The Gold report |
| `energy_features.csv`, `energy_labels_separate.csv` | Feature table and the separate optional target |
| `quarantine_log.csv`, `conflicts_log.csv` | Rejected records with reasons; same-revision conflicts |
| `correction_before_after.json` | Two Delta versions around the correction batch |
| `late_arrival.json` | Coverage of the original day before/after the late batch |
| `trace_indicator.json` | One Gold indicator traced to Silver, its revisions and the Bronze line |
| `crosscheck_reference.json` | Spark output vs the independent Python implementation |
| `checkpoint_completed_batches.json` | The resume point |
| `chart_two_buildings_2026-06-08.png` | Two buildings on one day, missing intervals shown as gaps |
| `run_manifest.json` | Commit id, versions, dataset hashes, totals |
