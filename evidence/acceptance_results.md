# Acceptance test results

Dataset: `data/sample` · overall: **PASSED**

## ✅ Reference example (guide, four-interval window, threshold 20 kWh)

_Before correction and late reading: 22 kWh, 50 %. Final: 50 kWh, 75 %, 1 spike, 1 quarantined._

| Check | Expected | Observed | Result |
|---|---|---|---|
| total after test_batch_02 (kWh) | `22.000` | `22.000` | pass |
| coverage after test_batch_02 (%) | `50.000` | `50.000` | pass |
| final total (kWh) | `50.000` | `50.000` | pass |
| final coverage (%) | `75.000` | `75.000` | pass |
| final spike intervals (> 20 kWh) | `1` | `1` | pass |
| quarantined records | `1` | `1` | pass |

## ✅ Replay the same batch

_No new logical readings; total consumption and spike intervals do not change._

| Check | Expected | Observed | Result |
|---|---|---|---|
| same batch id (test_batch_01) again -> status | `SKIPPED_ALREADY_COMPLETED` | `SKIPPED_ALREADY_COMPLETED` | pass |
| same file under a new batch id -> duplicate events | `6` | `6` | pass |
| new or corrected readings from the replay | `0` | `0` | pass |
| logical readings in Silver | `7` | `7` | pass |
| window total (kWh) | `50.000` | `50.000` | pass |
| window spike intervals | `1` | `1` | pass |
| Silver current table unchanged (content hash) | `edcffa462b837571ffb8f3fbd764ca057fef5b2bb494b004d78f0199346cebe7` | `edcffa462b837571ffb8f3fbd764ca057fef5b2bb494b004d78f0199346cebe7` | pass |
| Bronze keeps the redelivered receipts (rows added) | `6` | `6` | pass |

## ✅ Resume a run

_Stop after a completed batch, resume from the checkpoint; results match a full run._

| Check | Expected | Observed | Result |
|---|---|---|---|
| third batch stopped half-way (simulated crash) | `true` | `true` | pass |
| checkpoint after the crash | `['test_batch_01', 'test_batch_02']` | `['test_batch_01', 'test_batch_02']` | pass |
| statuses on resume | `['SKIPPED_ALREADY_COMPLETED', 'SKIPPED_ALREADY_COMPLETED', 'COMPLETED_AFTER_RESUME', 'COMPLETED']` | `['SKIPPED_ALREADY_COMPLETED', 'SKIPPED_ALREADY_COMPLETED', 'COMPLETED_AFTER_RESUME', 'COMPLETED']` | pass |
| current identical to the full run | `edcffa462b837571ffb8f3fbd764ca057fef5b2bb494b004d78f0199346cebe7` | `edcffa462b837571ffb8f3fbd764ca057fef5b2bb494b004d78f0199346cebe7` | pass |
| revisions identical to the full run | `21b6f40df025db34d59390fd30e496885d380df90b43096f87f049352856d3ce` | `21b6f40df025db34d59390fd30e496885d380df90b43096f87f049352856d3ce` | pass |
| ledger identical to the full run | `ed6bb1c66d636532406618fd270f3dabc8ab19018d898a1d9f951c77ab938401` | `ed6bb1c66d636532406618fd270f3dabc8ab19018d898a1d9f951c77ab938401` | pass |
| quarantine identical to the full run | `620de5318f2a37b003c9a7e367d51cf720ac2843498313d98d7565e694929ab4` | `620de5318f2a37b003c9a7e367d51cf720ac2843498313d98d7565e694929ab4` | pass |
| conflicts identical to the full run | `61e97f3d69baabe646b2583f7f52082e24d7cab4c107fd82a583f09532b63fda` | `61e97f3d69baabe646b2583f7f52082e24d7cab4c107fd82a583f09532b63fda` | pass |
| gold identical to the full run | `c99afe0f204e85dd0b3881f2c8ab70910e549ea0e192375d1cc4bd20325fbdf5` | `c99afe0f204e85dd0b3881f2c8ab70910e549ea0e192375d1cc4bd20325fbdf5` | pass |

## ✅ Correct a reading

_The targeted key and its indicator change, an unaffected building does not; an older revision does not bring back the old value._

| Check | Expected | Observed | Result |
|---|---|---|---|
| T1 07:15Z at Delta version 1 (revision, kWh) | `(1, '12.000')` | `(1, '12.000')` | pass |
| T1 07:15Z at Delta version 2 (revision, kWh) | `(2, '16.000')` | `(2, '16.000')` | pass |
| TB1 2026-06-07 total before -> after (kWh) | `('22.000', '26.000')` | `('22.000', '26.000')` | pass |
| TB2 2026-06-07 (unaffected building) unchanged | `["('TB2', '2026-06-07', '4', '35.000', '0', '4.170', 'PARTIAL')"]` | `["('TB2', '2026-06-07', '4', '35.000', '0', '4.170', 'PARTIAL')"]` | pass |
| older revision 1 resent later -> outcome | `1` | `1` | pass |
| final value of T1 07:15Z (revision, kWh) | `(2, '16.000')` | `(2, '16.000')` | pass |

## ✅ Late arrival

_Coverage of the original interval improves; the reading is not counted on its arrival day when that day is different._

| Check | Expected | Observed | Result |
|---|---|---|---|
| late reading's interval local date | `2026-06-07` | `2026-06-07` | pass |
| late batch arrival local date | `2026-06-08` | `2026-06-08` | pass |
| TB1 2026-06-07 accepted intervals before -> after | `(2, 3)` | `(2, 3)` | pass |
| TB1 2026-06-07 coverage % before -> after | `('2.080', '3.130')` | `('2.080', '3.130')` | pass |
| window coverage % before -> after | `('50.000', '75.000')` | `('50.000', '75.000')` | pass |
| TB1 2026-06-08 (arrival day) accepted intervals | `0` | `0` | pass |
| late readings in the batch report | `1` | `1` | pass |

## ✅ Invalid record

_Appears in quarantine with a specific reason; counted in neither the total nor the coverage._

| Check | Expected | Observed | Result |
|---|---|---|---|
| quarantine rows | `1` | `1` | pass |
| reason | `NEGATIVE_KWH` | `NEGATIVE_KWH` | pass |
| batch_id | `test_batch_02` | `test_batch_02` | pass |
| raw value kept | `-4.0` | `-4.0` | pass |
| invalid key absent from Silver current | `None` | `None` | pass |
| window total excludes it (kWh) | `50.000` | `50.000` | pass |
| window accepted intervals exclude it | `3` | `3` | pass |

## ✅ No future leakage

_Recompute a historical feature row after a correction and a late reading: with the same prediction time the row stays the same._

| Check | Expected | Observed | Result |
|---|---|---|---|
| rows for prediction times before 2026-06-07T08:35:00Z | `4` | `4` | pass |
| identical after the correction and the late reading | `["('T1', 'TB1', '2026-06-07T08:10:00Z', '2026-06-07T07:15:00Z', '12.000', '40', '11.000', '2', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-07T08:25:00Z', '2026-06-07T07:15:00Z', '12.000', '55', '12.000', '1', 'false', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:10:00Z', '2026-06-07T07:45:00Z', '7.000', '10', '8.750', '4', 'true', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:25:00Z', '2026-06-07T07:45:00Z', '7.000', '25', '9.000', '3', 'false', 'true', '11', 'Sunday')"]` | `["('T1', 'TB1', '2026-06-07T08:10:00Z', '2026-06-07T07:15:00Z', '12.000', '40', '11.000', '2', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-07T08:25:00Z', '2026-06-07T07:15:00Z', '12.000', '55', '12.000', '1', 'false', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:10:00Z', '2026-06-07T07:45:00Z', '7.000', '10', '8.750', '4', 'true', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:25:00Z', '2026-06-07T07:45:00Z', '7.000', '25', '9.000', '3', 'false', 'true', '11', 'Sunday')"]` | pass |
| T1 @ 08:25Z still sees revision 1 (12 kWh) | `12.000` | `12.000` | pass |
| T1 @ 08:40Z sees revision 2 (16 kWh) | `16.000` | `16.000` | pass |
| T1 @ 08:10Z window does not include the late 24 kWh | `2` | `2` | pass |

## ✅ Spark matches the Python reference (test set)

_Gold and features are identical._

| Check | Expected | Observed | Result |
|---|---|---|---|
| Gold rows | `["('TB1', '2026-06-07', '3', '50.000', '1', '3.130', 'PARTIAL')", "('TB1', '2026-06-08', '0', 'null', '0', '0.000', 'NO_DATA')", "('TB2', '2026-06-07', '4', '35.000', '0', '4.170', 'PARTIAL')", "('TB2', '2026-06-08', '0', 'null', '0', '0.000', 'NO_DATA')"]` | `["('TB1', '2026-06-07', '3', '50.000', '1', '3.130', 'PARTIAL')", "('TB1', '2026-06-08', '0', 'null', '0', '0.000', 'NO_DATA')", "('TB2', '2026-06-07', '4', '35.000', '0', '4.170', 'PARTIAL')", "('TB2', '2026-06-08', '0', 'null', '0', '0.000', 'NO_DATA')"]` | pass |
| feature rows | `["('T1', 'TB1', '2026-06-07T08:10:00Z', '2026-06-07T07:15:00Z', '12.000', '40', '11.000', '2', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-07T08:25:00Z', '2026-06-07T07:15:00Z', '12.000', '55', '12.000', '1', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-07T08:40:00Z', '2026-06-07T07:15:00Z', '16.000', '70', 'null', '0', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-08T06:10:00Z', '2026-06-07T07:45:00Z', '24.000', '1330', 'null', '0', 'false', 'true', '9', 'Monday')", "('T2', 'TB2', '2026-06-07T08:10:00Z', '2026-06-07T07:45:00Z', '7.000', '10', '8.750', '4', 'true', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:25:00Z', '2026-06-07T07:45:00Z', '7.000', '25', '9.000', '3', 'false', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:40:00Z', '2026-06-07T07:45:00Z', '7.000', '40', '9.000', '2', 'false', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-08T06:10:00Z', '2026-06-07T07:45:00Z', '7.000', '1330', 'null', '0', 'false', 'true', '9', 'Monday')"]` | `["('T1', 'TB1', '2026-06-07T08:10:00Z', '2026-06-07T07:15:00Z', '12.000', '40', '11.000', '2', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-07T08:25:00Z', '2026-06-07T07:15:00Z', '12.000', '55', '12.000', '1', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-07T08:40:00Z', '2026-06-07T07:15:00Z', '16.000', '70', 'null', '0', 'false', 'true', '11', 'Sunday')", "('T1', 'TB1', '2026-06-08T06:10:00Z', '2026-06-07T07:45:00Z', '24.000', '1330', 'null', '0', 'false', 'true', '9', 'Monday')", "('T2', 'TB2', '2026-06-07T08:10:00Z', '2026-06-07T07:45:00Z', '7.000', '10', '8.750', '4', 'true', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:25:00Z', '2026-06-07T07:45:00Z', '7.000', '25', '9.000', '3', 'false', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-07T08:40:00Z', '2026-06-07T07:45:00Z', '7.000', '40', '9.000', '2', 'false', 'true', '11', 'Sunday')", "('T2', 'TB2', '2026-06-08T06:10:00Z', '2026-06-07T07:45:00Z', '7.000', '1330', 'null', '0', 'false', 'true', '9', 'Monday')"]` | pass |
