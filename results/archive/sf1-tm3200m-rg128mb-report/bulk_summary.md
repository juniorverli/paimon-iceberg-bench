| SF | Variant | Runs | Write time, s (median, min-max) | Rows/s (median) | Objects | MB written | Commit ms (median) | B: Iceberg publish ms (median) | Polaris commit ms (median) | Verified |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | A: Paimon native | 3 | 39.7 (27.6-66.0) | 218,195 | 69 | 255 | 61 | n/a | n/a | yes |
| 1 | B: Paimon + Iceberg metadata | 3 | 32.3 (29.6-40.5) | 267,810 | 117 | 256 | 79 | 112 | 10 | yes |
| 1 | C: native Iceberg | 3 | 29.5 (23.8-46.6) | 293,851 | 48 | 239 | 66 | n/a | 12 | yes |
