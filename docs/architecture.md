# Architecture

```mermaid
flowchart LR
    subgraph SRC[Sources - simulated, fixed seed]
        E["meter_events<br/>JSONL micro-batches<br/>every 3 h"]
        R["meter_registry.csv"]
        S["building_schedule.csv"]
    end

    subgraph BRONZE[Bronze - keep it raw]
        BE["bronze.meter_events<br/>raw_json + batch_id, source_file,<br/>file_sha256, available_at"]
        BR["bronze.meter_registry"]
        BS["bronze.building_schedule"]
    end

    CK[("checkpoint<br/>completed_batches.json")]

    subgraph SILVER[Silver - clean and correct]
        RULES{{"rules.py<br/>validate · dedupe ·<br/>conflict · revision"}}
        LED["event_ledger"]
        Q["quarantine<br/>+ reason + batch_id"]
        C["conflicts"]
        RH["reading_revisions<br/>every valid revision +<br/>first available_at"]
        CUR["readings_current<br/>highest revision per<br/>meter_id + interval_start"]
        DM["dim_meter"]
        DS["dim_schedule"]
    end

    subgraph GOLD[Gold - report]
        G["building_energy_daily<br/>building x local date"]
    end

    subgraph FEAT[Features - ready for AI]
        F["energy_features<br/>meter_id + prediction_at<br/>as-of revision history"]
        L["energy_labels<br/>separate target"]
    end

    QR["batch quality reports"]

    E --> BE --> RULES
    R --> BR --> DM
    S --> BS --> DS
    DM --> RULES
    RULES --> LED & Q & C & RH
    RULES -- MERGE --> CUR
    CUR -- affected building-days, MERGE --> G
    DM --> G
    RH -- "available_at <= prediction_at<br/>interval ended" --> F
    DS --> F
    CUR --> L
    RULES --> QR
    G -.-> CK
    QR -.-> CK
```

## One micro-batch, step by step

| # | Step | Table(s) | Idempotent because |
|---|---|---|---|
| 1 | Skip if the checkpoint already lists the `batch_id` | `completed_batches.json` | same id → no-op |
| 2 | Append every line as received | `bronze.meter_events` | Bronze is checked for the `batch_id` first |
| 3 | Load ledger + revisions for this batch's keys, apply `rules.classify_batch` | Silver views | rules are pure functions |
| 4 | Append ledger, quarantine, conflicts, new revisions | Silver | on resume, rows of a crashed attempt are deleted by `batch_id` first |
| 5 | MERGE highest revision | `readings_current` | `WHEN MATCHED AND s.revision > t.revision` |
| 6 | Recompute affected building-days, MERGE | `building_energy_daily` | recomputed from Silver, not incremented |
| 7 | Save report, then checkpoint | reports, checkpoint | written atomically (temp file + rename) |

## Clocks

* `interval_start` — when the energy was used (UTC). Decides the local date of a reading.
* `received_at` — when the meter provider received the reading (from the message).
* `available_at` — when the batch reached the pipeline (simulated clock). Decides *what was known when*:
  lateness, the revision history and the feature cut-off.
* `loaded_at` — wall-clock time of the Spark write, for audit only (never used in logic).
