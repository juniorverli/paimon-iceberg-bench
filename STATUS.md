# STATUS: benchmark paused

The owner paused the work to free memory on the laptop. Nothing is running; the `pib-*` stack was brought down and its volumes removed (results are saved as JSON under `results/`). TPC-H data generated for the runs is still on disk under `data/` (git-ignored, about 5.6 GB: `sf0_1`, `sf1_0`, `sf3_0`); delete it with `rm -rf data/` and regenerate with `uv run pib gen --sf N`.

## What is done

- Stack in `compose.yaml`: RustFS 1.0.7, Polaris 1.9.1, Kafka 4.2.2, Flink 2.2.2 (image with Paimon 2.1.1, Iceberg 1.12.0, Kafka connector, Hadoop client). Spark 4.0.5 (profile `maintenance`, for Iceberg maintenance in phase 2) is defined but **never built or run**. Trino was removed per the scope change.
- Python CLI `pib` (uv): `up`, `down`, `gen`, `bulk`, `stream`, `report`.
- Data: DuckDB `tpch` generator (all 8 tables, CSV + Parquet) and the seeded change-stream generator with a DuckDB oracle.
- Phase 1 (bulk write, variants A, B, C) is implemented, run and verified at SF1. Metrics: Flink REST job and vertex durations and records/bytes, task-manager commit log, Polaris access log (request time), object-store file layout, per-run environment record and CPU interference meter.
- Phase 2 (change stream) is **implemented but not run**: `src/pib/stream.py`, `src/pib/maintenance.py`, `src/pib/report_stream.py`, `pib stream catchup|sweep`. It has had no end-to-end test, not even at tiny scale. Expect bugs.
- 25 unit tests (`uv run pytest`), ruff clean. CI: unit job on every push; a stack smoke job exists but is manual only (`workflow_dispatch`) because it has never run on a GitHub runner.

## What was measured

Phase 1 only. All runs verified: row counts and per-column aggregates of all 8 tables read back with Flink (and DuckDB for B and C) equal the DuckDB oracle.

**SF1, 3 repetitions each, variant order rotated** (`results/runs/`, `results/bulk_summary.md`). Task manager 3200 MB, Parquet row group 128 MB (default), zstd level 1 for all variants, Flink heartbeat timeout default.

| Variant | Write time, s (median, min-max) | Rows/s | Objects | MB |
|---|---|---|---|---|
| A: Paimon | 39.7 (27.6-66.0) | 218k | 69 | 255 |
| B: Paimon + Iceberg metadata | 32.3 (29.6-40.5) | 268k | 117 | 256 |
| C: native Iceberg | 29.5 (23.8-46.6) | 294k | 48 | 239 |

The spread is as large as the differences between variants. Other processes on the laptop (builds from other sessions) used 0.3 to 1.8 cores during these runs and the host was swapping at times, so **no ranking of A, B and C at SF1 is supported by this data.** What is reasonably solid: commits are tiny in a bulk load (median 60-80 ms per commit; B's Iceberg publish after a Paimon commit about 110 ms, of which the Polaris request itself is about 10 ms), and the write time is dominated by reading CSV and writing Parquet. B costs 48 more objects than A (Iceberg metadata) and no extra data bytes.

**SF3, partial, and not comparable across directories** (the task manager memory differs, so never compare runs from different directories):

| Directory | TM memory | Parquet row group | Contents |
|---|---|---|---|
| `results/sf3-tm3200/` | 3200 MB | 128 MB | A rep 1 (87.4 s), B rep 1 (140.3 s); C failed (see below) |
| `results/sf3-tm4096m-rowgroup128mb/` | 4096 MB | 128 MB | A rep 1 (96.8 s), B rep 1 (109.2 s); C failed, OOM error text in `sf3-C-lineitem-OOM-tm4096m.txt` |
| `results/sf3-lineitem-trial-4096m-rowgroup32mb/` | 4096 MB | 32 MB | lineitem only, A (61.7 s), B (69.0 s); C was started and killed when the pause arrived. Its `verify` is false by construction (only one table was loaded) |
| `results/failed/` | 3200 MB | 128 MB | the two failed C attempts at 3200 MB (heartbeat timeout, then OOM) |

A at SF3 took 87 s in one run and 97 s in another with only the task manager memory changed, and B took 140 s and 109 s: single runs here say very little.

## The SF3 Iceberg (variant C) lineitem failure

Variant C cannot write TPC-H lineitem at SF3 (18 million rows) with this setup on this machine. The same `INSERT INTO ... SELECT` on Paimon (A, B) succeeds with the same task manager.

- With 3200 MB task manager (2.2 GB heap): first attempt, `Heartbeat of TaskManager ... timed out` after 174 s; with the heartbeat timeout raised to 600 s, the task manager died with `java.lang.OutOfMemoryError: Java heap space` (thrown in `IcebergStreamWriter`) after about 540 s.
- With 4096 MB task manager (2.9 GB heap): same `OutOfMemoryError: Java heap space`, after 532 s.
- The failing job is always `insert-into_tgt.<namespace>.lineitem`, the batch job with two `IcebergStreamWriter` subtasks.

Diagnosis (not proven): heap use of the Iceberg writer grows with the amount of data written and is not bounded by the Parquet row group buffer alone. I suspect the default 128 MB row groups with dictionary and compression buffers in two writers, plus the file-size roll at 512 MB, but I did not take a heap dump. The host was also swapping (4 GB swap in use, other sessions running), which turned the first failure into a heartbeat timeout. Paimon needs less heap for the same write. This is a finding about this setup, not about Iceberg in general.

What I was testing when paused: setting the Parquet row group to 32 MB for **all** variants (now the default in `src/pib/sqlgen.py`, `ROW_GROUP_BYTES`). With that, A and B completed lineitem at SF3 (61.7 s and 69.0 s job time, 19 and 25 objects, 516 MB). Whether C completes with it is unknown.

**Important:** the code now has the 32 MB row group default, but the SF1 results in `results/runs/` were measured with 128 MB. Re-measure SF1 under the final configuration before using it.

## Other findings from setup and smoke tests (not yet in the README)

- Polaris 1.9.1 accepts Paimon's commits through the REST catalog (`metadata.iceberg.storage = rest-catalog`) when the Polaris catalog's base location is `<paimon warehouse>/iceberg`; Paimon writes the Iceberg metadata under the table's Polaris location and the data files stay in the Paimon table directory. Polaris did not reject them (no field-id-0 problem on Polaris' side). DuckDB 1.5.6 reads B's Iceberg view (verified, row aggregates match). DuckDB 2.0.1 was not tested.
- During an early test with Trino 484 (since removed), an INSERT into B's Iceberg view through Polaris succeeded: Polaris does not enforce read-only on the Paimon-managed Iceberg table. Not re-verified and not tested for what Paimon does on its next commit.
- Trino 484 has no Paimon connector, so variant A could only ever have been read with Flink.
- Flink sql-client exits 0 on failed statements: failures are detected from the output and the REST job states (`flink.run_sql`).
- Paimon needs `classloader.check-leaked-classloader: false` on a session cluster after many jobs ("Trying to access closed classloader").
- A task manager was OOM-killed once by the host while DuckDB generated SF3 data in the same session; data generation is now limited to 3 GB and 4 threads, and `flink.ensure_cluster()` restarts a dead task manager.

## What remains

1. Re-run SF1 under the final configuration (same task manager memory, row group, heartbeat for all variants) and raise the repetitions to 5.
2. SF3 for all three variants with equal memory (3 to 5 repetitions); check that C completes with 32 MB row groups; if it still fails, report that as a result and use SF2 as the larger scale. SF10 only if memory allows (the oracle already uses Parquet views for large SF).
3. Phase 2: first run `pib stream catchup --sf 0.01 --events 3000` as an end-to-end test of `stream.py`, then build the Spark image (`docker compose --profile maintenance build spark`) and test `maintenance.py` for C (Iceberg `rewrite_data_files` with `rewrite-all`, `expire_snapshots`, `remove_orphan_files`). Then `pib stream catchup --sf 1 --reps 3` and `pib stream sweep --sf 0.1` (checkpoint 10/60/300 s, Paimon `full-compaction.delta-commits` 1/5/20, about 2 hours).
4. Charts for phase 2 (`report_stream.py` is untested), README results section and a "which variant for which latency budget" paragraph (write-side only), a quiet-machine check before measured runs.
5. Decide whether the CI smoke job should run on PRs after one manual run succeeds.

## Resume commands

```sh
uv sync
uv run pib up                              # stack + Polaris bootstrap (builds the Flink image; Maven downloads)
uv run pib gen --sf 1                      # data/ is git-ignored; sf1_0 and sf3_0 may still exist
uv run pib bulk --sf 1 --reps 5 --force    # re-measure SF1 under the final configuration
uv run pib bulk --sf 3 --reps 3            # SF3; needs about 12 GB free RAM, watch for swapping
uv run pib stream catchup --sf 0.01 --events 3000 --reps 1   # end-to-end test of phase 2 first
uv run pib report
uv run pytest && uv run ruff check src tests
uv run pib down -v                         # frees the memory again
```

Before measuring, check `podman ps` and the host load (other sessions' builds disturbed these runs). Each result JSON records foreign CPU use (`cpu.foreign_cores`) and foreign containers; the harness flags runs above 3 foreign cores and repeats them once.
