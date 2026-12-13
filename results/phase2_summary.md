#### Visibility, pooled over all markers of the valid runs (seconds)

| Variant | Measure | Runs | Markers | p50 | p95 | p99 | max | over 20 s |
|---|---|---|---|---|---|---|---|---|
| A: Paimon | commit estimate | 3 | 453 | 4.8 | 10.0 | 10.0 | 10.1 | 0.0 % |
| B: Paimon + Iceberg view | probe | 5 | 755 | 8.0 | 12.0 | 14.0 | 20.1 | 0.1 % |
| B: Paimon + Iceberg view | commit estimate | 5 | 755 | 5.9 | 10.4 | 12.2 | 17.8 | 0.0 % |
| C: Iceberg | probe | 5 | 755 | 6.2 | 10.4 | 12.2 | 12.4 | 0.0 % |
| C: Iceberg | commit estimate | 5 | 755 | 4.9 | 9.3 | 10.1 | 10.7 | 0.0 % |

#### Live runs: median of the runs (min to max)

| Metric | A: Paimon | B: Paimon + Iceberg view | C: Iceberg |
|---|---|---|---|
| Valid runs | 3 | 5 | 5 |
| Visibility p50, probe (s) | n/a | 8.0 (6.0 to 8.0) | 6.1 (6.1 to 8.1) |
| Visibility p95, probe (s) | n/a | 12.0 (10.0 to 12.1) | 10.3 (10.2 to 12.2) |
| Visibility p99, probe (s) | n/a | 12.1 (10.1 to 17.1) | 10.4 (10.4 to 12.4) |
| Last marker visible after (s) | n/a | 2.1 (2.0 to 4.1) | 2.4 (2.4 to 2.4) |
| Visibility p50, commit-based estimate (s) | 4.8 (4.3 to 6.0) | 5.9 (5.0 to 6.5) | 4.9 (4.6 to 6.1) |
| Visibility p95, commit-based estimate (s) | 8.9 (8.3 to 10.0) | 9.9 (9.1 to 11.0) | 8.9 (8.6 to 10.1) |
| Checkpoint end to end p50 (ms) | 31 (26 to 31) | 836 (825 to 980) | 43 (40 to 54) |
| Checkpoint end to end p95 (ms) | 51 (31 to 500) | 930 (874 to 3,941) | 78 (59 to 100) |
| Checkpoint end to end p99 (ms) | 60 (36 to 696) | 1,189 (1,134 to 7,333) | 107 (84 to 410) |
| Commit per table p50 (ms) | 123 (113 to 136) | 234 (217 to 329) | 114 (107 to 131) |
| Commit per table p95 (ms) | 286 (151 to 297) | 289 (262 to 1,088) | 139 (114 to 153) |
| Commit per table p99 (ms) | 335 (178 to 2,171) | 460 (358 to 1,492) | 176 (152 to 213) |
| B: Iceberg publish after Paimon commit p50 (ms) | n/a | 101 (92 to 145) | n/a |
| Polaris commit request p50 (ms) | n/a | 21 (19 to 24) | 14 (12 to 18) |
| Stack CPU, average cores | 0.52 (0.48 to 0.53) | 0.78 (0.73 to 0.84) | 0.46 (0.45 to 0.53) |
| Files on RustFS after the stream | 624 (623 to 633) | 1,153 (1,153 to 1,153) | 638 (621 to 641) |
| Data MB after the stream | 60.7 (60.7 to 60.9) | 710.4 (710.1 to 710.6) | 27.6 (27.6 to 27.6) |
| Metadata MB after the stream | 0.6 (0.6 to 0.6) | 1.8 (1.8 to 1.8) | 3.0 (2.8 to 3.0) |
| C: live delete files at the end (orders + lineitem) | n/a | n/a | 218 (213 to 221) |
| DuckDB read of orders after the stream (s) | n/a | 0.03 (0.03 to 0.03) | 3.68 (3.60 to 4.01) |
| DuckDB read of lineitem after the stream (s) | n/a | 0.08 (0.07 to 0.15) | 676.13 (670.41 to 777.96) |

#### Catch-up runs: median of the runs (min to max)

| Metric | A: Paimon | B: Paimon + Iceberg view | C: Iceberg |
|---|---|---|---|
| Valid runs | 3 | 3 | 3 |
| Throughput (events/s) | 70,159 (64,405 to 96,587) | 46,196 (42,064 to 64,322) | 95,663 (71,565 to 101,626) |
| Stream job (s) | 2.1 (1.6 to 2.3) | 3.2 (2.3 to 3.6) | 1.6 (1.5 to 2.1) |
| Checkpoints in the job | 1 (1 to 1) | 1 (1 to 1) | 1 (1 to 1) |
| Commit per table p95 (ms) | 87 (45 to 96) | 315 (239 to 450) | 104 (104 to 132) |
| Stack CPU, average cores | 2.03 (1.45 to 2.03) | 1.88 (1.86 to 2.66) | 1.70 (1.58 to 1.99) |
| DuckDB read of lineitem after the stream (s) | n/a | 0.07 (0.06 to 0.07) | 593.64 (590.88 to 594.05) |
| DuckDB read of lineitem after maintenance (s) | n/a | 0.06 (0.06 to 0.07) | 0.18 (0.17 to 0.18) |
| Maintenance: compaction (s) | 2.6 (2.3 to 2.8) | 0.5 (0.5 to 0.6) | 5.6 (5.5 to 5.7) |
| Maintenance: expire snapshots (s) | 0.0 (0.0 to 0.0) | 0.0 (0.0 to 0.0) | 2.2 (2.1 to 2.2) |
| Stream job plus maintenance (s) | 4.7 (3.9 to 5.1) | 3.8 (2.9 to 4.2) | 9.3 (9.2 to 9.9) |
| Files after the stream | 81 (81 to 81) | 189 (189 to 189) | 68 (68 to 68) |
| Files after maintenance | 73 (73 to 73) | 163 (163 to 163) | 66 (66 to 66) |
| MB after the stream | 30.2 (30.2 to 30.2) | 52.4 (52.4 to 52.4) | 26.8 (26.8 to 26.8) |
| MB after maintenance | 27.1 (27.1 to 27.1) | 27.3 (27.3 to 27.3) | 24.7 (24.6 to 24.7) |

All catch-up runs verified after the stream and after maintenance: yes.

#### Paired ratios (same repetition number, same rotation of variant order)

| Block | Metric | Ratio | Pairs | Median | Min | Max | Per repetition |
|---|---|---|---|---|---|---|---|
| live | probe_p50_s | C/B | 5 | 0.76 | 0.76 | 1.34 | 0.76 0.76 0.76 1.01 1.34 |
| live | probe_p95_s | C/B | 5 | 0.85 | 0.85 | 1.22 | 0.85 0.85 0.85 1.02 1.22 |
| live | final_marker_s | C/B | 5 | 1.16 | 0.60 | 1.18 | 1.16 0.60 1.16 1.18 1.17 |
| live | commit_est_p95_s | B/A | 3 | 1.19 | 1.08 | 1.24 | 1.24 1.08 1.19 |
| live | commit_est_p95_s | C/A | 3 | 0.97 | 0.88 | 1.11 | 0.97 0.88 1.11 |
| live | checkpoint_ms_p50 | B/A | 3 | 31.61 | 27.97 | 31.88 | 31.61 27.97 31.88 |
| live | checkpoint_ms_p50 | C/A | 3 | 1.68 | 1.65 | 1.74 | 1.74 1.68 1.65 |
| live | bytes_mb_after_stream | B/A | 3 | 11.61 | 11.57 | 11.62 | 11.61 11.62 11.57 |
| live | bytes_mb_after_stream | C/A | 3 | 0.50 | 0.50 | 0.50 | 0.50 0.50 0.50 |
| live | stack_cores | B/A | 3 | 1.60 | 1.49 | 1.64 | 1.60 1.49 1.64 |
| live | stack_cores | C/A | 3 | 0.96 | 0.89 | 1.01 | 1.01 0.89 0.96 |
| catchup | events_per_s | B/A | 3 | 0.72 | 0.44 | 0.92 | 0.44 0.92 0.72 |
| catchup | events_per_s | C/A | 3 | 1.36 | 0.74 | 1.58 | 0.74 1.36 1.58 |
| catchup | events_per_s | C/B | 3 | 1.70 | 1.49 | 2.20 | 1.70 1.49 2.20 |
| catchup | total_with_maintenance_s | B/A | 3 | 0.74 | 0.61 | 1.07 | 1.07 0.61 0.74 |
| catchup | total_with_maintenance_s | C/A | 3 | 1.96 | 1.84 | 2.54 | 2.54 1.96 1.84 |

#### Probe minus commit-based estimate, per run (seconds)

| Variant | Rep | p05 | p50 | p95 | Probe earlier than estimate |
|---|---|---|---|---|---|
| B | 1 | 0.9 | 1.7 | 2.2 | 0 % |
| B | 2 | 0.6 | 1.7 | 1.9 | 1 % |
| B | 3 | 1.9 | 2.1 | 2.2 | 0 % |
| B | 4 | 0.4 | 0.4 | 2.4 | 0 % |
| B | 5 | 1.0 | 1.0 | 1.2 | 0 % |
| C | 1 | 1.4 | 1.5 | 1.8 | 0 % |
| C | 2 | 1.2 | 1.4 | 1.7 | 0 % |
| C | 3 | 0.8 | 0.9 | 1.1 | 0 % |
| C | 4 | 1.1 | 1.2 | 1.4 | 0 % |
| C | 5 | 1.9 | 2.0 | 2.3 | 0 % |

#### Attempts that did not produce a valid run (change stream, SF0.1)

| Attempt | Reason |
|---|---|
| `results/invalid/stream-live-sf0.1-a-c10-fc0-rep1-ABORTED-kafka-oom.txt` | REJECTED (did not complete): stream-live-sf0.1-a-c10-fc0-rep1, attempt started 2026-12-12 15:01:49. |
| `results/invalid/stream-live-sf0.1-a-c10-fc0-rep1-FAILED.txt` | INVALID: SF0.1 input lacked part.csv and partsupp.csv (dataset generated before those tables were added; DONE stamp did not check table files). Fixed in datagen |
| `results/invalid/stream-live-sf0.1-a-c10-fc0-rep1-attempt1.json` | not judgeable: recorded before per-container stall and paging measurements existed |
| `results/invalid/stream-live-sf0.1-a-c10-fc0-rep1-paging.json` | not judgeable: recorded before per-container stall and paging measurements existed |
| `results/invalid/stream-live-sf0.1-b-c10-fc1-rep1-FAILED.txt` | INVALID: SF0.1 input lacked part.csv and partsupp.csv (dataset generated before those tables were added; DONE stamp did not check table files). Fixed in datagen |
| `results/invalid/stream-live-sf0.1-b-c10-fc1-rep1-attempt1.json` | stack IO stall 0.135 > 0.05 |
| `results/invalid/stream-live-sf0.1-b-c10-fc1-rep1-paging.json` | not judgeable: recorded before per-container stall and paging measurements existed |
| `results/invalid/stream-live-sf0.1-c-c10-rep1-ABORTED.txt` | INVALID (aborted, no run JSON): stream-live-sf0.1-c-c10-rep1, attempt of 2026-12-12 12:50. |
| `results/invalid/stream-live-sf0.1-c-c10-rep1-FAILED.json` | RuntimeError: flink sql 'load_c-c10' failed (41s): ['[ERROR] Could not execute SQL statement. Reason:'] failed_jobs=['insert-into_tgt.r_c_c10_sf0_1.lineitem'] |
| `results/invalid/stream-live-sf0.1-c-c10-rep1-FAILED.txt` | RuntimeError: flink sql 'load_c-c10' failed (41s): ['[ERROR] Could not execute SQL statement. Reason:'] failed_jobs=['insert-into_tgt.r_c_c10_sf0_1.lineitem'] |
| `queue catchup B:fc1@10 rep1 2026-12-13T01:19:43` | failed: ConnectionError: HTTPConnectionPool(host='127.0.0.1', port=8081): Max retries exceeded with url: /jobs/overview (Caused by NewConnectionError("HTTPConnection(ho |
