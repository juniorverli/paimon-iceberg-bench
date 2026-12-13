| SF | Variant | Runs | Write time, s (median, min-max) | Rows/s (median) | Objects | MB written | Commit ms (median) | B: Iceberg publish ms (median) | Polaris commit ms (median) | Verified |
|---|---|---|---|---|---|---|---|---|---|---|
| 3 | A: Paimon native | 1 | 78.9 (78.9-78.9) | 329,277 | 71 | 771 | 82 | n/a | n/a | yes |
| 3 | B: Paimon + Iceberg metadata | 1 | 83.0 (83.0-83.0) | 312,919 | 119 | 771 | 96 | 164 | 17 | yes |
| 3 | C: native Iceberg | 1 | 89.8 (89.8-89.8) | 289,192 | 48 | 723 | 88 | n/a | 16 | yes |
