# Data dictionary

Units: energy in **kWh per 15-minute interval** (not a cumulative meter total), `DECIMAL(10,3)`.
Timestamps: **UTC** (`TIMESTAMP`, Spark session time zone UTC). Local dates: **Asia/Riyadh** (UTC+03:00, no DST).

## Sources

### `meter_events.jsonl` (one JSON object per line)
| Field | Type | Meaning |
|---|---|---|
| `event_id` | string | Message id from the provider. A redelivery repeats it. |
| `meter_id` | string | Meter that measured the interval. |
| `interval_start` | ISO-8601 with zone | Start of the 15-minute interval. Must sit on :00, :15, :30 or :45. |
| `received_at` | ISO-8601 with zone | When the provider received the reading. Must be ≥ interval end. |
| `kwh` | JSON number ≥ 0 | Energy used during the interval. `0` is a real value; missing is not zero. |
| `revision` | integer ≥ 1 | 1 = first value; higher = a provider correction. |

### `meter_registry.csv`
`meter_id` (key) · `building_id` · `building_name` · `building_type` · `high_kwh_threshold` (kWh per interval).

### `building_schedule.csv`
`building_id` + `weekday` (key, all 7 weekdays required) · `open_local` · `close_local` (`HH:MM`, local time,
close is exclusive). **A closed day is a row with both times empty.**

## Bronze
| Table | Key | Columns |
|---|---|---|
| `bronze/meter_events` | `batch_id` + `line_number` | `raw_json` (exact line), `batch_id`, `source_file`, `source_system`, `file_sha256`, `available_at`, `loaded_at` |
| `bronze/meter_registry`, `bronze/building_schedule` | — | raw CSV columns as strings + `batch_id = reference_v1`, `source_file`, `file_sha256`, `loaded_at` |

## Silver
| Table | Key | Columns / meaning |
|---|---|---|
| `dim_meter` | `meter_id` | typed registry |
| `dim_schedule` | `building_id`, `weekday` | typed schedule + `is_closed` |
| `event_ledger` | `event_key` | every message id seen once: `payload_sha256`, `outcome`, `batch_id`, `available_at`, `line_number` |
| `quarantine` | `batch_id`, `line_number` | rejected message: `reason`, raw field values, `raw_json` |
| `conflicts` | `meter_id`, `interval_start`, `revision`, `batch_id` | same key + revision, different value: `accepted_kwh`, `rejected_kwh`, both event ids |
| `reading_revisions` | `meter_id`, `interval_start`, `revision` | every valid revision with `available_at` = first time it was available, `is_late` |
| `readings_current` | `meter_id`, `interval_start` | the highest valid revision (business key of a reading) |

Quarantine reasons: `MALFORMED_JSON`, `MISSING_FIELD:<name>`, `BAD_IDENTIFIER`, `BAD_TIMESTAMP:<field>`,
`NOT_ALIGNED_15MIN`, `UNKNOWN_METER`, `BAD_KWH_NOT_A_NUMBER`, `BAD_KWH_NOT_FINITE`, `NEGATIVE_KWH`, `BAD_REVISION`,
`RECEIVED_BEFORE_INTERVAL_END`, `EVENT_ID_REUSED_WITH_DIFFERENT_CONTENT`.

Message outcomes (exactly one per message): `NEW_READING`, `CORRECTED_READING`, `STALE_REVISION`, `DUPLICATE_EVENT`,
`DUPLICATE_READING`, `CONFLICT`, `QUARANTINED`.

## Gold: `building_energy_daily` — key `building_id` + `local_date`
| Column | Meaning |
|---|---|
| `total_kwh` | Sum of current valid readings that day. **NULL when no reading exists** (≠ 0). |
| `spike_intervals` | Readings with `kwh > high_kwh_threshold` (strictly greater). |
| `expected_intervals` | Intervals scheduled for metering: 96 per local day (meters record 24/7). |
| `accepted_intervals` | Unique valid intervals received. |
| `missing_intervals` | expected − accepted. |
| `coverage_pct` | accepted ÷ expected × 100, 2 decimals. |
| `completeness` | `COMPLETE`, `PARTIAL` (total is incomplete) or `NO_DATA`. |
| `total_is_partial` | True when coverage < 100 %: show the total as partial. |
| `last_updated_batch` | Batch that last recomputed the row. |

## Features: `energy_features` — key `meter_id` + `prediction_at`
| Column | Meaning |
|---|---|
| `last_known_interval_start`, `last_known_kwh` | Latest *ended* interval with a value *available* at `prediction_at` (24 h look-back). |
| `minutes_since_last_known` | Minutes between that interval's end and `prediction_at`. |
| `avg_4_intervals_kwh` | Mean of the values available for the last four ended intervals. |
| `readings_in_window`, `window_complete` | How many of the four were available; `true` only when all four. |
| `is_operating_hours` | From the published schedule at `prediction_at` (local time). |
| `hour_local`, `weekday_local` | Calendar context in Asia/Riyadh. |

Visibility rule: a revision is used only if `available_at <= prediction_at` and `interval_start + 15 min <= prediction_at`;
among visible revisions of an interval, the highest wins.

`energy_labels` (separate, optional): `target_next_hour_kwh` = final current kWh of the next four intervals,
`target_intervals_known`. Never an input to the features.
