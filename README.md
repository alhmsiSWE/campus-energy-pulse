# Campus Energy Pulse · نبض الحرم

**Owner:** Fahad Alanazi — [@alhmsiSWE](https://github.com/alhmsiSWE)
**Context:** optional enrichment challenge of *SDA-DSC-214 Modern Data Engineering for AI Systems* [@SDAIAAcademy] (https://github.com/SDAIAAcademy) × King
Saud University. Not part of the course grade; kept in its own repository.

## The problem

A fictional university's building-operations team wants to know **where electricity use rose, when it rose, and whether
a reading can be trusted** before acting on it. Meter readings (kWh per 15-minute interval) arrive in small batches with
duplicates, late readings, provider corrections and invalid records; building details and opening hours come from
separate files.

This project builds a re-runnable pipeline — **Bronze → Silver → Gold → AI features** — with PySpark and Delta Lake
that:

1. reports consumption per building and local day, the intervals above each building's threshold, and how complete
   the data is (**Gold: `building_energy_daily`**);
2. prepares features to predict next-hour consumption without using any information that was not available at
   prediction time (**`energy_features`**);
3. proves with run evidence that replaying a batch does not double results, a correction changes only what it should,
   and a bad reading never reaches a report.

```
 simulated sources          Bronze                 Silver                         Gold / Features
 ─────────────────     ────────────────     ─────────────────────────     ──────────────────────────
 meter_events.jsonl ─▶ every message as  ─▶ validate → quarantine        ─▶ building_energy_daily
  (3-hour batches)     received + batch_id   dedupe   → event_ledger          (building × local date)
 meter_registry.csv ─▶ + file hash +        conflict → conflicts
 building_schedule  ─▶ arrival time         revisions → reading_revisions ─▶ energy_features (as-of)
                              │             MERGE    → readings_current      energy_labels (separate)
                              └── checkpoint: completed batch ids ── batch quality report per batch
```
Full diagram: [docs/architecture.md](docs/architecture.md)

## How to run it (fresh environment)

### Google Colab (recommended)
1. Open `notebooks/Campus_Energy_Pulse.ipynb` in Colab:
   `https://colab.research.google.com/github/alhmsiSWE/campus-energy-pulse/blob/main/notebooks/Campus_Energy_Pulse.ipynb`
2. `Runtime → Change runtime type` → **CPU**, runtime version **2026.07** (Python 3.12).
3. `Runtime → Run all` (about 10–15 minutes). The first cell clones this repository, installs
   [`requirements.txt`](requirements.txt) and Java 17.

### Locally (Linux/macOS)
Requirements: Python 3.10–3.12 and Java 17 (`JAVA_HOME` set).
```bash
git clone https://github.com/alhmsiSWE/campus-energy-pulse.git && cd campus-energy-pulse
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python scripts/generate_data.py      # data/sample (test set) + data/demo (seed 20260607)
python -m pytest -q                  # 46 unit tests, no Spark needed
jupyter notebook notebooks/Campus_Energy_Pulse.ipynb   # then "Run All"
```

### Order of the steps (inside the notebook)
0 setup → 1 generate data → 2 unit tests → 3 start Spark → 4 process every micro-batch (Bronze → Silver → Gold +
checkpoint) → 5 batch quality reports → 6 quarantine and conflicts → 7 Gold → 8 correction before/after (Delta
versions) and late arrival → 9 features → 10 cross-check with the Python reference → 11 trace one indicator →
12 chart → 13 acceptance tests → 14 write `evidence/` → 15 publish evidence (optional).

## Data (simulated, fixed seed)

| | Test set `data/sample` | Demo `data/demo` |
|---|---|---|
| Purpose | known results (the guide's example) | realistic week with every problem type |
| Buildings / meters | 2 / 2 | 3 / 3 (Engineering Hall, Central Library, Sports Center) |
| Period | 2 local days | 7 local days (2026-06-07 → 2026-06-13), 96 intervals per day |
| Batches | 4 | 56 regular (every 3 h) + redelivery + late + correction |
| Scripted problems | duplicate event, negative kWh, conflict, correction, older revision resent, late reading | + unknown meter, misaligned time, null / text kWh, malformed JSON, revision 0, a batch redelivered, 12 readings 2 days late, a gap never delivered, a zero-consumption day, a day with no data, a value equal to the threshold |

Field definitions, keys and units: [docs/data_dictionary.md](docs/data_dictionary.md).

## Key decisions (details in [docs/decisions.md](docs/decisions.md))
* **Business key** of a reading: `meter_id + interval_start`. A message is not a reading: every message gets exactly one
  outcome, and the batch report proves the outcomes add up.
* **15-minute grain** is kept because the meters and the spike threshold are per interval; coarser views can always be
  derived, a hidden spike cannot.
* **UTC** everywhere; daily indicators and schedules in **Asia/Riyadh** (no DST → 96 intervals per day). A **closed day**
  is a schedule row with both times empty.
* **Corrections:** the highest valid revision wins; lower revisions stay in history; same revision with a different
  value is logged as a conflict and never applied automatically. The MERGE itself refuses to lower a revision.
* **Late data** (> 4 h after the interval ended) goes to its own interval's day; only that building-day is recomputed.
* **Missing ≠ zero:** no readings → `total_kwh = NULL`, `NO_DATA`; incomplete day → `PARTIAL` with coverage %.
* **No future data in features:** the revision history stores when each revision first became available, and every
  feature row only sees revisions with `available_at <= prediction_at` for intervals that had ended.
* **Crash safety:** a batch is complete only after Silver, Gold and its report are saved; then it is checkpointed. A
  crashed attempt is rolled back by `batch_id` and processed again.

## Acceptance tests
Run on the real Spark/Delta pipeline with the test set (`src/cep/acceptance.py`); results in
[`evidence/acceptance_results.md`](evidence/acceptance_results.md).

| Case | Evidence |
|---|---|
| Reference example | 22 kWh / 50 % before the correction and late reading; final **50 kWh, 75 %, 1 spike, 1 quarantined** |
| Replay the same batch | same id → skipped; same file as a new id → all duplicates; Silver content hash, total and spikes unchanged |
| Resume a run | crash in the middle of batch 3, new process resumes from the checkpoint; all six table hashes equal a full run |
| Correct a reading | 12 → 16 kWh between two Delta versions; TB1 total 22 → 26; TB2 unchanged; the old revision resent stays ignored |
| Late arrival | TB1 2026-06-07 coverage 2.08 % → 3.13 %; arrival day 2026-06-08 unchanged |
| Invalid record | quarantined with `NEGATIVE_KWH` and its `batch_id`; excluded from total and coverage |
| No future leakage | historical feature rows identical after the correction and late reading |
| Spark = Python reference | Gold and feature rows identical (also checked on the full demo in the notebook) |

## Repository layout
```
notebooks/Campus_Energy_Pulse.ipynb   main notebook (run this)
src/cep/config.py                     constants, time helpers, dataset files
src/cep/rules.py                      every transformation rule (single source of truth)
src/cep/generator.py                  reproducible data generator (fixed seed)
src/cep/spark_pipeline.py             PySpark + Delta Lake pipeline, checkpoint, Gold/feature SQL
src/cep/reference.py                  pure-Python implementation used for tests and cross-checks
src/cep/acceptance.py                 the acceptance tests on Spark
src/cep/evidence.py                   trace, before/after, chart, evidence files
tests/                                46 unit tests (pytest), incl. a SQLite check of the Spark SQL logic
data/sample/                          small test set with expected.json (committed)
data/demo/                            regenerated from the seed (not committed)
docs/                                 architecture, data dictionary, decisions
evidence/                             outputs of an actual run (see evidence/README.md)
```
Large or temporary outputs (`outputs/`: Delta tables, checkpoints) are not committed.

## Version of the evidence
The commit that produced the evidence is recorded in [`evidence/run_manifest.json`](evidence/run_manifest.json)
(`git_commit`), together with package versions and dataset hashes.

## Hardest problem
Delta Lake has no transaction across several tables, so a crash in the middle of a batch could leave Silver half
updated. The fix: each batch is rolled back by `batch_id` on resume and is only checkpointed after Gold and its report
are saved. The resume acceptance test crashes a batch on purpose and shows every table hash equals a clean full run.

## How this project was built
I took on this optional challenge on top of the graded course project and kept it in its own repository.
I used an AI assistant (Claude, by Anthropic) as a pair programmer: it drafted the code, tests and
documentation from the challenge guide, and the design decisions are documented in `docs/decisions.md`.

My part:
- **Scope and direction:** I chose to take on the challenge, kept it to the guide's required minimum
  plus all six acceptance tests, and decided how the work was split into stages (see the commit history).
- **Real-engine validation:** the code was first tested on a simulated Spark. I ran the first full
  end-to-end run on real PySpark 3.5.8 + Delta Lake 3.3.3 in Colab: 59 micro-batches, 1,962 messages.
- **Verification:** I checked that all 8 acceptance groups passed and that Spark's output matched the
  independent Python implementation exactly (21 Gold rows, 168 feature rows, every batch counter).
- **Publishing:** I published the code with its commit history and the evidence of that run, with a
  run manifest recording the code commit, package versions and dataset hashes.

## Out of scope
Real Kafka, schema-change tests and a forecasting model (the optional extensions), several meters per building,
daylight-saving time zones, concurrent writers and cloud deployment.
