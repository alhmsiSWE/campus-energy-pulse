# Decisions and transformation rules

Every rule below lives in `src/cep/rules.py` and has a unit test in `tests/`.

## Time
* **Store and compare in UTC.** Display daily indicators and schedules in **Asia/Riyadh** (UTC+03:00). Riyadh has no
  daylight saving, so every local day has exactly 96 intervals.
* A reading belongs to the local date of its `interval_start`, never to the day it arrived.

## Why 15-minute granularity
The meters produce 15-minute interval energy, and the spike threshold is defined per interval. Keeping the native
grain means a spike is never averaged away, coverage is countable (96 per day), and coarser views (hourly, daily) can
always be derived. Aggregating earlier would lose both.

## Validation (first failing rule wins → quarantine with that reason)
Valid JSON object → required fields present → ids are strings → timestamps parse **and carry a zone** →
`interval_start` on a 15-minute boundary → meter exists in the registry → `kwh` is a finite JSON number ≥ 0 →
`revision` is an integer ≥ 1 → `received_at` is not before the interval ended.
Strings such as `"10.5"` are rejected for `kwh`: the provider contract says number, and silently converting would hide
a contract change.

## Duplicates, conflicts and revisions (business key `meter_id + interval_start`)
| Situation | Outcome | Effect |
|---|---|---|
| Same `event_id`, same content, delivered again | `DUPLICATE_EVENT` | dropped from processing; the receipt stays in Bronze |
| Same `event_id`, different content | quarantined | an id must not be reused |
| New id, same key + revision + value | `DUPLICATE_READING` | no-op |
| Same key + revision, **different value** | `CONFLICT` | logged to `conflicts`; the accepted value is never replaced automatically |
| Higher revision | `CORRECTED_READING` | becomes current; previous revision stays in history |
| Lower (or earlier-unseen) revision | `STALE_REVISION` | kept in history, never overwrites current |
| Invalid revision (e.g. negative) | quarantined | cannot overwrite anything |

The current-table MERGE also carries `WHEN MATCHED AND s.revision > t.revision`, so even a bug upstream cannot lower a
revision.

## Late data
A reading is **late** when it reaches the pipeline more than **4 hours** after its interval ended (normal delivery uses
3-hour micro-batches, so on-time readings arrive within 3 h 05 min). Late readings are accepted into their own interval
and the affected building-day is recomputed.

## Coverage and missing data
Coverage = unique valid intervals ÷ 96 scheduled intervals. Messages, duplicates and quarantined records never count.
A building-day with no readings has `total_kwh = NULL` and `completeness = NO_DATA`; a real zero day has
`total_kwh = 0.000` and full coverage. Any day below 100 % is flagged `PARTIAL` so the total is read as incomplete.

## Recovery and replay
* A batch is complete only after Silver, Gold and its report are saved; then its id goes into the checkpoint.
* Replaying a completed batch id is a no-op. Redelivering the same file under a new id is processed, and every message
  becomes `DUPLICATE_EVENT`.
* If a run crashes after writing Bronze but before the checkpoint, the next run finds the batch in Bronze, deletes that
  batch's Silver rows (by `batch_id`), rebuilds the current values of its keys from the remaining history, and processes
  it again. This is the only place a lower revision may be restored (to undo an unfinished attempt).
* Single writer only: this is a teaching-scale protocol, not a distributed exactly-once system.

## Features without future data
Each feature row uses only revisions with `available_at <= prediction_at` for intervals that had ended. Because the
revision history stores when each revision first became available, recomputing an old row after a correction or a late
reading gives exactly the same row. The next-hour target is built separately and never joined back.

## Implementation choice
The rules are pure Python functions applied to each small micro-batch on the driver (a batch is ~40 messages), and
Spark + Delta Lake store, version, MERGE, aggregate (Gold) and compute the as-of features (Spark SQL). One rule set is
therefore shared by the Spark pipeline and the pure-Python reference used to cross-check it. At real scale the
classification step would move into Spark joins against the ledger and history tables.

## Out of scope
Real Kafka (optional extension A), schema evolution tests (B), a forecasting model (C), multiple meters per building,
daylight-saving time zones, concurrent writers, cloud deployment, and real university or personal data.
