# paimon-iceberg-bench

What it costs, on the write side, to write the same data with Apache Flink as Apache Paimon, as Paimon with Iceberg metadata, or as native Apache Iceberg, measured on one laptop.

## The question

A team writes with Flink, including upserts and deletes, and wants its tables readable by Iceberg engines. There are three ways to get there:

| Variant | What Flink writes | Catalog |
|---|---|---|
| **A: Paimon** | Paimon primary-key tables | Paimon filesystem catalog on the object store |
| **B: Paimon + Iceberg metadata** | the same Paimon tables, plus Iceberg metadata published on every Paimon commit (`metadata.iceberg.storage = rest-catalog`) | Paimon is the writer's source of truth; the Iceberg view is registered in Apache Polaris |
| **C: Iceberg** | native Iceberg v2 tables with a primary key, upsert mode (equality deletes), Flink Iceberg sink | Apache Polaris (Iceberg REST) |

Only the write path is measured: write time and throughput, commit and checkpoint cost, files and bytes, catalog latency, and how long a change takes to become visible to a reader. There are no query benchmarks. Tables are read back only to check correctness and to probe visibility. A is the control: it shows what Paimon costs without Iceberg metadata.

## TL;DR

What was measured: the change-stream comparison at small scale (TPC-H SF0.1, `orders` and `lineitem`, 150,000 change events, 10 s checkpoints, a 2 GB task manager, RustFS on a local disk, one shared laptop). It has 13 valid live runs (A 3, B 5, C 5) and 9 valid catch-up runs (3 per variant). The bulk-load comparison (SF1, SF2) and the sweeps over checkpoint interval and compaction frequency did not run (see [What ran and what did not](#what-ran-and-what-did-not)).

- **Correctness.** All 22 valid runs end with identical row counts and checksums in every variant: `orders` 156,938 rows and `lineitem` 628,282. These match the DuckDB oracle. B's Iceberg view showed the final state at the end of every run.
- **Time until a change is visible, at 10 s checkpoints.** Both Iceberg variants are well inside a 20 s p95. Over all markers, the p95 is 12.0 s for B and 10.4 s for C, the p99 is 14.0 s and 12.2 s, and the worst marker is 20.1 s and 12.4 s. The per-run ranges overlap (p95: B 10.0 to 12.1 s, C 10.2 to 12.2 s), the paired ratios point both ways (C/B 0.85 to 1.22), and the probe resolves only 2 s, so neither is faster. A, the control, has no Iceberg reader; its commit-based estimate is a p95 of 8.9 s (8.3 to 10.0). Visibility is set by the checkpoint interval, not by the table format.
- **What B costs the writer.** B needs `full-compaction.delta-commits = 1` so that its Iceberg view keeps up. With that setting:
  - checkpoints take 28 to 32 times longer than A's (median 836 ms against 31 ms);
  - the stack uses 1.5 to 1.6 times A's CPU;
  - after a 5-minute stream, B holds 11.6 times A's bytes on the object store (710 MB against 61 MB). Every commit rewrites the buckets, and Paimon's default retention still references every copy. Expiring snapshots brings B back to A's size.
- **What C costs the reader.** C writes cheaply (checkpoint median 43 ms, commit p95 139 ms). Its upserts leave equality deletes for the reader to apply: after the live stream, DuckDB 1.5.6 took 670 to 778 s to read C's `lineitem` (about 218 live delete files), against 0.07 to 0.15 s for B's view. In the catch-up runs, the same read took 0.18 s after compaction. On the bulk path, C's Flink upsert writer holds every key written since the last checkpoint on the heap. That is why a batch load of SF3 `lineitem` ran out of memory at 4 GB (earlier, one observation).
- **Throughput.** The catch-up drains finish in 1.5 to 3.6 s, so start-up and the final commit dominate them. C drained 1.5 to 2.2 times faster than B in each pair; A overlaps both. These are weak numbers, not a sustained-throughput result.

## Architecture

```mermaid
flowchart LR
    D[DuckDB tpch<br/>CSV + Parquet] -->|bulk: CSV files| F[Flink 2.2.2<br/>batch / streaming SQL]
    G[seeded change-stream<br/>generator] -->|JSONL, replayed| K[(Kafka 4.2.2)]
    K -->|debezium-json| F
    F -->|A, B: Paimon sink| S[(RustFS<br/>S3 on local disk)]
    F -->|C: Iceberg sink| S
    F -.->|B: Iceberg metadata publish| P[Apache Polaris 1.9.1<br/>Iceberg REST]
    F -.->|C: commit| P
    P --- S
    O[DuckDB oracle] -.->|expected counts and checksums| V{verify}
    S -.->|read back: Flink, DuckDB| V
    P -.->|marker probe: DuckDB, every 2 s| M[visibility]
```

Everything runs in one Compose project (rootless Podman here). Variants run one after another, each in its own namespace that is dropped and deleted after the run, so no variant reads or competes with another's files.

## Versions

| Component | Version |
|---|---|
| Flink | 2.2.2 (java17 image) |
| Paimon | 2.1.1 (`paimon-flink-2.2`, `paimon-s3`, `paimon-iceberg`) |
| Iceberg Flink runtime | 1.12.0 (`iceberg-flink-runtime-2.2`, `iceberg-aws-bundle`) |
| Flink Kafka connector | 5.1.0-2.2 |
| Hadoop client | 3.4.3 |
| Apache Polaris | 1.9.1 (in-memory persistence) |
| RustFS | 1.0.7 |
| Kafka | 4.2.2 (KRaft, one broker) |
| Spark | 4.0.5 with Iceberg 1.12.0, only for Iceberg maintenance after the change stream |
| DuckDB | 1.5.6 (data generator, oracle, read-back, visibility probe); 2.0.1 tried for interoperability |

All images are pinned to exact tags and have arm64 builds. Jars come from Maven Central and are checked against the published SHA-1. Flink 2.2.2 is the newest Flink that both Paimon 2.1.1 and Iceberg 1.12.0 ship connectors for.

## Configuration

Identical for all variants unless a row says otherwise. Everything not listed is the default of the component.

| Setting | Value | Why |
|---|---|---|
| Parallelism | 2 (one task manager, 4 slots) | fits the laptop; equal for all |
| Task manager memory | phase 1: 4096 MB for SF1 and SF2, 6144 MB for the SF3 runs; phase 2 at SF0.1: 2048 MB with a 2560 MB container limit and no swap (the SF0.01 correctness runs used 4096 MB) | phase 1: see "The SF3 Iceberg out-of-memory failure"; phase 2: the host was evicting pages during 4096 MB runs, and SF0.1 needs far less (C's peak heap scales with rows per checkpoint) |
| Container memory limits (phase 2) | task manager 2560 MB, job manager 1152 MB, Kafka 640 MB, Polaris 512 MB, RustFS 256 MB, no swap for any container of the stack | see "Host control and invalid runs" |
| `taskmanager.memory.managed.fraction` | 0.05 (default 0.4) | none of the sinks use Flink managed memory here; the writers need task heap |
| `taskmanager.memory.network.max` | 128 MB | small job graphs; leaves heap for the writers |
| `heartbeat.timeout` | 600 s (default 50 s) | the host is shared; a task manager stalled by paging should not be declared dead |
| `classloader.check-leaked-classloader` | false | Paimon on a long-lived session cluster otherwise fails with "Trying to access closed classloader" |
| `web.checkpoints.history` | 1000 (default 10) | measurement only: keeps every checkpoint of a run in the REST history |
| State backend | hashmap, checkpoints on a local volume | equal for all |
| File format | Parquet, zstd level 1, row group 128 MB | set explicitly for both formats; 128 MB is the default of both |
| Primary keys | TPC-H keys (`lineitem`: `l_orderkey, l_linenumber`) on every table, all variants | the change stream needs them |
| Paimon (A, B) | primary-key tables, `bucket` = 2 for the large tables and 1 for `region`, `nation`, `supplier`, `customer`; default merge engine (deduplicate); no snapshot retention override | |
| Paimon `full-compaction.delta-commits` | phase 2 only, per configuration (fc = 1, 5, 20 or unset) | B's Iceberg view only shows fully compacted data |
| B only | `metadata.iceberg.storage = rest-catalog` and the `metadata.iceberg.rest.*` options pointing at Polaris | |
| Iceberg (C) | format v2, unpartitioned, primary key declared (`NOT ENFORCED`), upsert mode for the change stream (`upsert-enabled` hint) | |
| Polaris catalog | base location `s3://warehouse/lake/iceberg`, the Paimon warehouse is `s3://warehouse/lake` | Polaris only accepts metadata under the table location, which is where Paimon writes it |
| Kafka topics | one partition per table | keeps per-key order |
| Inputs | TPC-H from DuckDB `CALL dbgen(sf)`; change stream seed 42, mix 70 % updates, 20 % inserts, 10 % deletes, uniform keys | the generator stamp, CSV sizes and the stream file's SHA-256 are stored with every run |

Every run records the effective task-manager memory configuration from Flink's REST API, the versions, the host (CPU, memory, kernel, Podman, disk), the catalog state before the run, and the inputs.

Two settings changed during the work and both are recorded with the results they affected. The Parquet row group was 32 MB for a short while (a wrong guess at the cause of C's out-of-memory failure; only diagnostic runs used it). A and B had `snapshot.num-retained.min/max = 5/20` until phase 2 was run; it was removed because it expires Paimon snapshots during a stream while C keeps all of its snapshots. It has no effect on a bulk load, which writes one snapshot per table.


## Methodology

### What is measured, and where the numbers come from

| Metric | Source |
|---|---|
| Job duration, per-operator start, end, records and bytes | Flink REST API, `GET /jobs/<id>` |
| Checkpoint end-to-end duration, per checkpoint | Flink REST API, `GET /jobs/<id>/checkpoints` |
| Commit duration per table and checkpoint | task-manager log: Paimon `FileStoreCommitImpl` ("Ready to commit" to the last "Successfully commit snapshot" of that commit, so an APPEND plus a COMPACT snapshot count as one commit); Iceberg `IcebergFilesCommitter` ("Committed ... in N ms", with its data and delete file summary) |
| B: Iceberg publish after a Paimon commit | Paimon commit end paired with the end of the next Polaris table-update request for that table |
| Polaris commit latency | Polaris access log, request time (`%D`) of `POST .../tables/<t>` |
| Snapshots, data files, delete files | Paimon snapshot files; Iceberg table metadata from Polaris (snapshot summaries) |
| Files and bytes on the object store, small files | listing of the run's prefixes on RustFS, by role; "small" = data file under 1 MiB |
| Time until a change is visible to an Iceberg reader (B, C) | marker probe, below |
| Task-manager heap | Flink REST task-manager metrics, sampled every second during bulk loads |
| Host state | `free -h`, `/proc/meminfo`, swap counters, pressure-stall information (PSI) for memory, IO and CPU, foreign CPU time (cgroups), every container on the host, load, temperature, power |

### Phase 1: bulk write

- TPC-H `CALL dbgen(sf)` from DuckDB's `tpch` extension, all 8 tables, as pipe-delimited CSV for Flink and Parquet for the oracle.
- Flink batch SQL, one `INSERT INTO ... SELECT` job per table, one after another (`table.dml-sync`). "Write time" is the sum of the 8 job durations from the REST API.
- One untimed warm-up after each stack start (SF 0.01, every variant). Variant order rotates between repetitions (A B C, B C A, C A B).
- After each run every table is read back and compared with the DuckDB oracle: row count plus per-column sums (numbers), sums of string lengths and a date checksum. A by Flink (Paimon connector); B by Flink and by DuckDB through Polaris; C by Flink (Iceberg connector) and by DuckDB through Polaris. The check is outside every timing.

### Phase 2: change stream

- The stream is generated once from the TPC-H keys by a seeded generator and saved as JSONL with its parameters: updates to existing orders and line items, RF1-style inserts (a new order with 1 to 7 line items) and RF2-style deletes (an order and all its line items). Every run of every variant replays the same prefix of the same file into Kafka. Kafka records are Debezium JSON with before and after images.
- Each run starts from a fresh initial load of the same scale factor (batch), then starts a streaming job that reads both topics and writes `orders` and `lineitem`. The Kafka source is bounded at the exact end offsets, so the job ends by itself after a final checkpoint that commits everything.
- **catchup**: Kafka is filled first; the job drains the backlog as fast as it can. Throughput = events / job duration.
- **live** (checkpoint sweep): events are replayed at 500 events/s for 300 s while the job runs with a checkpoint interval of 10, 60 or 300 s. The same 150,000 events go to every configuration, so only the commit frequency changes.
- **Visibility.** Every 2 s of the replay, and once after the last event, a marker row (an `orders` row with a reserved key, its sequence number in `o_custkey`) is upserted through the same Kafka topic. For B and C a probe asks Polaris for the table's current metadata every 2 s and reads the marker with DuckDB. The time from a marker's Kafka timestamp to the first probe that sees it is the time until a change is visible to an Iceberg reader, with 2 s resolution. The last marker's lag is the time until a reader sees the final state. A has no Iceberg reader; its commit lag is taken from Paimon's snapshot metadata (snapshot time minus the trigger time of the checkpoint it commits), which is also reported for B and C as a cross-check. Marker rows are excluded from the correctness check.
- **Correctness**, asserted in code: the DuckDB oracle applies the same events to the initial tables; each variant's final tables must match it (row counts and checksums, including the deleted keys being gone). `pib report` also compares the checksums of all runs that replayed the same events and fails if any two variants disagree. For B, the Iceberg view is checked separately, because with `full-compaction.delta-commits` above 1 it may legitimately lag behind the Paimon table at the end of the job.
- **Maintenance** (catchup runs only): after the stream, A and B run Paimon `sys.compact` (full) and `sys.expire_snapshots` (keep 1) with Flink; C runs Iceberg `rewrite_data_files` (all files) and `expire_snapshots` (keep 1) with Spark. Orphan-file removal is left out for every variant: Iceberg refuses an `older_than` under 24 hours by default, and a job that finished cleanly leaves no orphans to remove. Times are the engines' own job times, without JVM start-up. The tables are verified again afterwards.

### Host control and invalid runs

The laptop is shared with other work that this benchmark does not control. The harness:

1. Waits before every timed run until the host has room for the task manager to grow to its configured size plus 1 GB, memory pressure (PSI "some", 60 s average) is below 5 %, the kernel is not evicting pages (swap-out at most 25 pages/s over a 30 s window, from `/proc/vmstat`) and at least 20 GB of disk is free. Swap occupancy and host swap-in are recorded but not gated on: on this host swap stays full of stale pages for hours, and other processes touching their old pages keep swap-in at 50 to 1000 pages/s even when nothing is evicted. The gate gives up after 20 minutes and the command stops with a message rather than holding the stack up. If this project's idle Flink JVMs hold more than 300 MB of swap, they are restarted first (the untimed initial load of every change-stream run warms them up again); a run that starts on paged-out JVMs would pay the swap-ins inside its measured window. The state at start, how long it waited and any restart are stored with the run. The DuckDB read-back after a run waits behind the same gate.
2. Measures, during the measured window, CPU time of everything that is not this stack (cgroups), pressure-stall time (PSI) of the host and of each of this stack's containers, and paging of the host and of each container. **Validity rule** (`src/pib/validity.py`, frozen on 2026-12-12 before the decisive change-stream series was measured; every run of a series is judged by the same rule, also when the report is rebuilt): a run is rejected if, during its measured window, any container of the stack was stalled on memory for more than 5 %, on CPU for more than 2 % or on IO for more than 5 % of the window (cgroup PSI "some"), the stack's containers paged more than 25 pages/s on average, other processes used more than 3 cores, or another container was busy at the start or end. The CPU and IO thresholds are about 3 to 4 times the highest per-container value of a baseline taken on the quietest stretch available (`results/diag/baseline-psi/`). Host-wide PSI and paging are stored next to every verdict but are not part of the rule: with no swap for the stack they mostly count other processes stalling on their own swapped-out pages. Rejected runs are kept in `results/invalid/` with the reason and listed in the results. Runs recorded before the per-container measurements existed cannot be judged by this rule and count as rejected.
3. Phase 2 runs with a hard memory limit on every container and no swap for them (compose `mem_limit`, and `memswap_limit` equal to it, which gives `memory.swap.max = 0` on each container's cgroup): task manager 2560 MB (process size 2048 MB), job manager 1152 MB (process size 896 MB, plus the SQL client that runs inside it), Kafka 640 MB (heap 320 MB; its limit also covers metaspace, direct buffers and the page cache charged to its cgroup), Polaris 512 MB (heap 256 MB), RustFS 256 MB; 5 GiB in total, the same for every variant. The limits were adjusted twice while the decisive series ran, each time after a container was OOM-killed by its own limit and the run aborted: Kafka 512 MB to 1024 MB (15:35), then task manager 2176 MB to 2560 MB and Kafka 1024 MB to 640 MB (16:3x; the task manager's JVM settings did not change, and a warm task manager uses about 2 GB of anonymous memory, so C's batch initial load had pushed it over 2176 MB). Runs completed before a change recorded no stopped container and no OOM kill in any container, so they are kept. Why: the host is shared and evicted pages continuously while other work ran; before this, the measured JVMs were paged out and back in during every run window (up to about 1000 pages/s for the stack's own containers), and every such run was invalid. Without swap the measured services stay resident, as on a server without swap; under pressure the host pages other processes instead, or its `earlyoom` stops this stack, which counts as a failed run. The setting exists only in `compose.yaml` and disappears with the stack. The limits and each container's memory use are stored with every run.
4. Records every foreign container and `free -h` at the start and end of each run.

### Statistics

Each scenario is repeated as independent runs (each with its own initial load), at least 3 times, 5 for the decisive change-stream scenario (10 s checkpoints). Reported: median with min and max, every run as a point in the charts, and per-repetition paired ratios. When the min-max ranges of two variants overlap, no ranking is claimed.


## Results

All numbers come from runs that the frozen validity rule accepts and that passed verification. `pib report` re-judges every stored run, so a run the rule rejects never reaches a table or chart. Each cell is the median of the runs, with the min to max in brackets. The full tables, with every metric and every run, are in [`results/phase2_summary.md`](results/phase2_summary.md) and the `results/phase2_*.csv` files.

### What ran and what did not

| Block (`queue.toml` step) | Plan | Valid | Attempts | Status |
|---|---|---|---|---|
| `decisive`: live, SF0.1, 500 events/s for 300 s, 10 s checkpoints; A (control), B fc=1, C | A 3, B 5, C 5 | A 3, B 5, C 5 | 16 since the rule was frozen (13 valid, 3 failed or rejected) | done |
| `catchup`: 150,000-event backlog, 10 s checkpoints, then maintenance | 3 each | 3 each | 10 (9 valid, 1 failed) | done |
| `bulk-sf2`, `bulk-sf1`: bulk load, 4 GB task manager | 3 each | 0 | 0 | **did not run** |
| `sweep-fc20`, `sweep-60s`, `sweep-300s`, `sweep-fc5`: B at fc = 20 and 5; all variants at 60 s and 300 s checkpoints | 3 each | 0 | 0 | **did not run** |

The bulk and sweep steps did not run because the queue's host gate never opened. Before the bulk step starts its stack, the gate requires 7,668 MB of available memory (a 4 GB task manager plus the rest of the stack plus 1 GB). From 06:26 on 2026-12-13 the shared laptop had about 5.3 GB available, while other work used the rest. The queue keeps waiting and retrying (`uv run pib queue status`). It was neither stopped nor changed, and the validity rule was not relaxed to make room. If the queue later completes those steps, `uv run pib report` adds them without other changes. Until then this repository has **no bulk-load result in the final configuration** and **no result for checkpoint intervals other than 10 s or for B with fc above 1**. So it cannot say how far B's Iceberg view falls behind with fc = 5 or 20, or how C's delete files grow at 60 s and 300 s checkpoints.

Four of the 13 live runs (A rep 1, B reps 1 and 2, C rep 2) ran before the container limits were last adjusted: task manager 2176 MB and Kafka 1024 MB, instead of 2560 MB and 640 MB. The JVM settings were the same. None of these runs had a stopped container or an OOM kill. The limit change is described under "Host control and invalid runs".

### Change stream: time until a change is visible (live, 10 s checkpoints)

![Visibility](results/phase2_visibility.png)

The **probe** is the time from a marker's Kafka timestamp until a DuckDB read through Polaris returns it, sampled every 2 s. It exists for B and C. The **commit-based estimate** is the time from the marker's Kafka timestamp to the commit of the first checkpoint triggered after it. It uses the Paimon snapshot time for A and B, and the Iceberg snapshot time for C. A has no Iceberg reader, so the estimate is its only number. The estimate is also computed for B and C so that A can be compared with them on the same terms. For every B and C run, the probe saw each marker between 0.4 and 2.4 s after the estimate, never earlier: about one probe interval plus the DuckDB read. For B the estimate is the Paimon table, not its Iceberg view.

Pooled over all markers (151 per run):

| Variant | Measure | Runs | p50 (s) | p95 (s) | p99 (s) | Worst (s) | Over 20 s |
|---|---|---|---|---|---|---|---|
| A: Paimon | commit-based estimate | 3 | 4.8 | 10.0 | 10.0 | 10.1 | 0 of 453 |
| B: Paimon + Iceberg view | probe | 5 | 8.0 | 12.0 | 14.0 | 20.1 | 1 of 755 |
| B: Paimon + Iceberg view | commit-based estimate | 5 | 5.9 | 10.4 | 12.2 | 17.8 | 0 of 755 |
| C: Iceberg | probe | 5 | 6.2 | 10.4 | 12.2 | 12.4 | 0 of 755 |
| C: Iceberg | commit-based estimate | 5 | 4.9 | 9.3 | 10.1 | 10.7 | 0 of 755 |

Per run:

| Metric | A: Paimon | B: Paimon + Iceberg view | C: Iceberg |
|---|---|---|---|
| Valid runs | 3 | 5 | 5 |
| Visibility p50, probe (s) | n/a | 8.0 (6.0 to 8.0) | 6.1 (6.1 to 8.1) |
| Visibility p95, probe (s) | n/a | 12.0 (10.0 to 12.1) | 10.3 (10.2 to 12.2) |
| Visibility p99, probe (s) | n/a | 12.1 (10.1 to 17.1) | 10.4 (10.4 to 12.4) |
| Visibility p50, commit-based estimate (s) | 4.8 (4.3 to 6.0) | 5.9 (5.0 to 6.5) | 4.9 (4.6 to 6.1) |
| Visibility p95, commit-based estimate (s) | 8.9 (8.3 to 10.0) | 9.9 (9.1 to 11.0) | 8.9 (8.6 to 10.1) |
| Last marker (end of stream) visible after (s) | n/a | 2.1 (2.0 to 4.1) | 2.4 (2.4 to 2.4) |

The last marker becomes visible quickly because the bounded job ends with an immediate final checkpoint. In a stream that never ends, the last change waits for the next periodic checkpoint like any other.

### Change stream: what it costs the writer (live, 10 s checkpoints)

![Per run](results/phase2_runs.png)

| Metric | A: Paimon | B: Paimon + Iceberg view | C: Iceberg |
|---|---|---|---|
| Checkpoint end to end p50 (ms) | 31 (26 to 31) | 836 (825 to 980) | 43 (40 to 54) |
| Checkpoint end to end p95 (ms) | 51 (31 to 500) | 930 (874 to 3,941) | 78 (59 to 100) |
| Checkpoint end to end p99 (ms) | 60 (36 to 696) | 1,189 (1,134 to 7,333) | 107 (84 to 410) |
| Commit per table and checkpoint p50 (ms) | 123 (113 to 136) | 234 (217 to 329) | 114 (107 to 131) |
| Commit per table and checkpoint p95 (ms) | 286 (151 to 297) | 289 (262 to 1,088) | 139 (114 to 153) |
| Commit per table and checkpoint p99 (ms) | 335 (178 to 2,171) | 460 (358 to 1,492) | 176 (152 to 213) |
| B: Iceberg publish after the Paimon commit p50 (ms) | n/a | 101 (92 to 145) | n/a |
| Polaris commit request p50 (ms) | n/a | 21 (19 to 24) | 14 (12 to 18) |
| Stack CPU, average cores over the run | 0.52 (0.48 to 0.53) | 0.78 (0.73 to 0.84) | 0.46 (0.45 to 0.53) |
| Files on RustFS after the stream | 624 (623 to 633) | 1,153 (1,153 to 1,153) | 638 (621 to 641) |
| Data MB after the stream | 60.7 (60.7 to 60.9) | 710.4 (710.1 to 710.6) | 27.6 (27.6 to 27.6) |
| Metadata MB after the stream | 0.6 | 1.8 | 3.0 (2.8 to 3.0) |
| C: live delete files at the end (`orders` + `lineitem`) | n/a | n/a | 218 (213 to 221) |
| DuckDB 1.5.6 read of `orders` after the stream (s) | n/a (no Iceberg reader) | 0.03 (0.03 to 0.03) | 3.68 (3.60 to 4.01) |
| DuckDB 1.5.6 read of `lineitem` after the stream (s) | n/a (no Iceberg reader) | 0.08 (0.07 to 0.15) | 676 (670 to 778) |

Memory: each container ran under its hard limit with no swap (task manager 2560 MB, see "Host control and invalid runs"). No valid run had an OOM kill or a stopped container. The harness does not record peak memory per container in phase 2, so no peak is reported.

### Change stream: catch-up and maintenance

| Metric | A: Paimon | B: Paimon + Iceberg view | C: Iceberg |
|---|---|---|---|
| Valid runs | 3 | 3 | 3 |
| Throughput (events/s) | 70,159 (64,405 to 96,587) | 46,196 (42,064 to 64,322) | 95,663 (71,565 to 101,626) |
| Stream job (s) | 2.1 (1.6 to 2.3) | 3.2 (2.3 to 3.6) | 1.6 (1.5 to 2.1) |
| Commit per table p95 (ms) | 87 (45 to 96) | 315 (239 to 450) | 104 (104 to 132) |
| Maintenance: compaction (s) | 2.6 (2.3 to 2.8), Flink | 0.5 (0.5 to 0.6), Flink | 5.6 (5.5 to 5.7), Spark |
| Maintenance: expire snapshots (s) | under 0.1 | under 0.1 | 2.2 (2.1 to 2.2) |
| Stream job plus maintenance (s) | 4.7 (3.9 to 5.1) | 3.8 (2.9 to 4.2) | 9.3 (9.2 to 9.9) |
| MB on RustFS after the stream, after maintenance | 30.2, 27.1 | 52.4, 27.3 | 26.8, 24.7 |
| Files after the stream, after maintenance | 81, 73 | 189, 163 | 68, 66 |
| DuckDB read of `lineitem` after the stream, after maintenance (s) | n/a | 0.07, 0.06 | 594 (591 to 594), 0.18 |

All catch-up runs were verified both after the stream and after maintenance. The catch-up job is so short (one checkpoint, under 4 s) that job start-up and the final commit dominate the throughput figure. Maintenance times are the engines' own job times, without JVM start-up.

### Paired ratios

Each ratio compares runs with the same repetition number. In the queue, a repetition runs the variants back to back in a rotated order. A rep 1, B reps 1 and 2, and C rep 2 were run by hand before the queue, on the same day and with the same settings except the container limits noted above. A ratio is called a difference only when the min to max ranges of the two variants do not overlap.

| Block | Metric | Ratio | Pairs | Median | Min to max | Ranges overlap? |
|---|---|---|---|---|---|---|
| live | visibility p50, probe | C/B | 5 | 0.76 | 0.76 to 1.34 | yes: no ranking |
| live | visibility p95, probe | C/B | 5 | 0.85 | 0.85 to 1.22 | yes: no ranking |
| live | visibility p95, commit-based estimate | B/A | 3 | 1.19 | 1.08 to 1.24 | yes: no ranking |
| live | visibility p95, commit-based estimate | C/A | 3 | 0.97 | 0.88 to 1.11 | yes: no ranking |
| live | checkpoint end to end p50 | B/A | 3 | 31.6 | 28.0 to 31.9 | no |
| live | checkpoint end to end p50 | C/A | 3 | 1.68 | 1.65 to 1.74 | no (both under 60 ms) |
| live | bytes after the stream | B/A | 3 | 11.6 | 11.6 to 11.6 | no |
| live | bytes after the stream | C/A | 3 | 0.50 | 0.50 to 0.50 | no |
| live | stack CPU cores | B/A | 3 | 1.60 | 1.49 to 1.64 | no |
| live | stack CPU cores | C/A | 3 | 0.96 | 0.89 to 1.01 | yes |
| catch-up | events/s | B/A | 3 | 0.72 | 0.44 to 0.92 | barely not (B max 64,322, A min 64,405) |
| catch-up | events/s | C/A | 3 | 1.36 | 0.74 to 1.58 | yes |
| catch-up | events/s | C/B | 3 | 1.70 | 1.49 to 2.20 | no |
| catch-up | job plus maintenance | C/A | 3 | 1.96 | 1.84 to 2.54 | no |
| catch-up | job plus maintenance | B/A | 3 | 0.74 | 0.61 to 1.07 | yes |

### Bulk load: earlier observations only

The bulk-load comparison in the final configuration did not run (above). Three earlier observations are kept, labelled, because they explain a finding. None of them is a result of the final configuration:

- **SF3, a 6144 MB task manager, one run per variant, before the validity rule existed** ([`results/sf3-tm6144m/bulk_summary.md`](results/sf3-tm6144m/bulk_summary.md)). The sum of the 8 job durations was A 78.9 s, B 83.0 s and C 89.8 s. These are single runs on a host that was paging: they show that all three complete at that size, not an order.
- **SF3 `lineitem`, C, a 4096 MB task manager** (2.9 GB task heap; [`results/diag/`](results/diag/)). The batch upsert job had not finished after 600 s, with the heap full (3,117 of 3,150 MB used) and `OutOfMemoryError` in the `IcebergStreamWriter` threads. The same job without a primary key finished in 29.2 s. The same job with the primary key as a bounded *streaming* job with 10 s checkpoints finished in 33.1 s, with a peak heap of 2,507 MB. With 6144 MB it finished, with a peak heap of 4,015 of 4,756 MB.
- **SF2 `lineitem`, C, 4096 MB**: finished, with a peak heap of 2,093 MB.

### Rejected and failed attempts

The validity rule was frozen at 15:00 on 2026-12-12, before the decisive series was measured. Since then, 4 change-stream attempts did not produce a valid run:

| Attempt | Why |
|---|---|
| live A rep 1, 15:01 | aborted: Kafka was OOM-killed by its own 512 MB container limit; capacity raised to 1024 MB, rule unchanged (`results/invalid/stream-live-sf0.1-a-c10-fc0-rep1-ABORTED-kafka-oom.txt`) |
| live B rep 1, 15:46 | rejected by the rule: stack IO stall 13.5 % of the window, against a limit of 5 % (`results/invalid/stream-live-sf0.1-b-c10-fc1-rep1-attempt1.json`) |
| live C rep 1, 15:54 | failed: the task manager was OOM-killed by its 2176 MB container limit during the batch initial load; limit raised to 2560 MB (`results/invalid/stream-live-sf0.1-c-c10-rep1-FAILED.json`) |
| catch-up B rep 1, 01:19 (queue) | failed: the Flink REST API refused connections (`ConnectionError` on port 8081); the queue repeated it (`results/queue/state.json`) |

Before the freeze, the series was attempted several times under earlier versions of the rule. Most of those attempts were rejected because the host was paging or other processes were using the CPU; 2 failed because their input lacked two tables, and 1 was stopped by the host's `earlyoom` during the DuckDB read-back. None of them counts. Their logs (`stream-decisive-attempt*.out`) and the run files that were kept are in [`results/invalid/`](results/invalid/), and the run files are listed with reasons in [`results/phase2_rejected_attempts.csv`](results/phase2_rejected_attempts.csv). Under the frozen rule, the kept files cannot be judged: they were recorded before per-container stall measurements existed. The 4 SF2 bulk runs from before the freeze cannot be judged under the rule and are in `results/invalid/` as `*-rejudged.json`.

## Interpretation

**Visibility is a checkpoint-interval property here.** Each variant makes a change visible at the first commit after it. With 10 s checkpoints, that gives an estimated median of 5 s and a p95 just under 10 s for all three. The Iceberg reader adds one probe interval and a metadata read on top. The probe medians of B (8.0 s) and C (6.1 s) are one probe step apart, and in two of the five pairs C is not ahead. With 2 s resolution and overlapping ranges this is not a difference. B's tail is longer: in one run its worst marker took 20.1 s. B's checkpoints include a full compaction, and a few of them took 3 to 7 s; a marker that arrives just before such a checkpoint waits for it.

**B: the Iceberg view costs a compaction at every checkpoint.** Paimon publishes Iceberg metadata only for fully compacted data. For the view to be as fresh as the Paimon table, B needs `full-compaction.delta-commits = 1`, so every checkpoint rewrites the buckets that changed. That is the 28 to 32 times longer checkpoint, the 1.5 to 1.6 times higher CPU and the extra commit time. It also explains the size: with the default snapshot retention (1 hour), every rewritten copy stays referenced during a 5-minute stream (`orders` kept all 62 snapshots of the run). That leaves 710 MB of data on the object store for about 27 MB of live table. Expiring snapshots removes it: after maintenance B is at 27.3 MB, A at 27.1 MB. In production this means B's storage, and its object-store request bill for rewrites, scales with the commit rate times the table size per bucket, and snapshot expiry has to be configured to match. A less frequent full compaction (fc = 5 or 20) would cut this cost and make the view lag. That trade-off was planned (`sweep-fc5`, `sweep-fc20`) but not measured.

**C: cheap writes, expensive reads until compacted.** C's upsert writer turns each update and delete into equality deletes. Writing them is cheap: C's checkpoints are 1.7 times A's but still under 60 ms at the median, and its commits are as fast as A's or faster. The cost moves to the reader. After 300 s at 500 events/s, about 218 live delete files cover a table of 628,282 rows. DuckDB 1.5.6 needed 11 to 13 minutes to read `lineitem`. In an early attempt the process doing that read grew to about 4 GB and pushed the shared host into `earlyoom` (see Threats to validity). A Spark `rewrite_data_files` (5.6 s) brings the read back to 0.18 s. Other engines apply equality deletes differently; only DuckDB 1.5.6 was measured. The same mechanism shows on the write side in batch: Flink's Iceberg upsert writer (`BaseEqualityDeltaWriter`) keeps every key it wrote since the last checkpoint in a heap map, so a batch job, which has no checkpoint until the end, needs heap in proportion to the rows per subtask. That is why C failed to load SF3 `lineitem` in batch with a 2.9 GB heap but succeeded as a bounded streaming job with 10 s checkpoints. For C, initial loads of large tables need either enough heap or checkpointed streaming.

**A, the control,** has the shortest checkpoints and no extra storage, but no Iceberg reader. It shows what B's Iceberg view costs and that C's write cost is close to Paimon's.

### Recommendation for flight-weather-streamhouse

The criteria, in order: correctness first, then p95 commit-to-reader under 20 s at 10 s checkpoints. A is the control. On this evidence:

1. **Correctness:** B and C both pass. In every valid run their final tables are identical to the oracle and to A, including deletes. B's Iceberg view was current at the end of every run with fc = 1.
2. **p95 commit-to-reader at 10 s checkpoints:** both pass with margin (B 12.0 s, C 10.4 s pooled; worst runs 12.1 s and 12.2 s). Neither is faster.
3. Because 1 and 2 do not separate them, the choice comes down to where the cost may go:
   - **B** puts it on the writer: compaction at every checkpoint, about 1.6 times the CPU, and storage churn that needs snapshot expiry. In return, readers always see compacted files (DuckDB read in under 0.2 s).
   - **C** puts it on the readers: equality deletes accumulate between compactions. It is the better fit only if a scheduled compaction (`rewrite_data_files`) runs often enough that readers never see hours of deletes. The Flink job also needs enough heap or checkpointed streaming for initial loads.
   - If the readers are DuckDB, as in this benchmark, **B is the safer choice**, and C needs a compaction job from day one.

Limits of this recommendation: SF0.1 at 500 events/s; the writer cost at the project's volume is not measured. RustFS on a local disk understates commit and publish latency on S3 or GCS, and that weighs more on B (an extra publish per commit) and on Polaris round trips. The fc and checkpoint-interval trade-offs did not run. Re-measure at the target volume on the target object store before committing.

## Interoperability findings

What is known, from the setup and from every valid run:

- **Polaris 1.9.1 accepts Paimon's Iceberg commits** through the REST catalog (`metadata.iceberg.storage = rest-catalog`) when the Polaris catalog's base location is `<paimon warehouse>/iceberg`. Paimon writes the Iceberg metadata under that location; the data files stay in the Paimon table directory.
- **DuckDB 1.5.6 reads B's Iceberg view and C's tables through Polaris** with correct results. This is verified in every valid run (row counts and checksums equal to the oracle), and it is also the visibility probe.
- **Polaris does not protect B's view from foreign writes.** In an early test with Trino 484 (since removed from the stack), an INSERT into B's Iceberg view through Polaris succeeded. Polaris does not know that Paimon owns the table. What Paimon does on its next commit after such a write was not tested, and the observation was not repeated.
- **Not verified: DuckDB 2.0.1.** `pib interop --duckdb 2.0.1` is implemented: it writes B and C at SF0.01 and reads them with the given DuckDB version in a throwaway environment. It needs the stack, and it was not run because the host had no room for the stack while the measurement queue was waiting for memory.

## Threats to validity

- **One laptop, shared.** Other sessions compiled code and ran containers during the measurements. Runs taken under memory pressure were discarded and repeated (see `results/invalid/`), but the remaining runs still share CPU, disk and memory with other work. Look at the spread, not only the median. The host also runs `earlyoom` configured to prefer killing `java`; once, when swap ran out during a read-back, it stopped this stack's task manager and Kafka, and that run was discarded (`results/invalid/`).
- **arm64 laptop, 10 cores, 14 GiB.** Absolute numbers will differ on x86 servers.
- **Small scale.** Only the change stream at SF0.1 was measured in the final configuration; the bulk load (SF1, SF2) did not run, and SF3 exists as single earlier observations. The change-stream results at SF0.1 (150,000 events at 500 events/s, a 2 GB task manager) are a small-scale result: they show how the variants behave relative to each other on this setup, not what they cost at production volume. Compaction backlogs, manifest growth and memory needs at production scale are not covered.
- **RustFS on a local NVMe disk understates commit latency.** A commit on S3 or GCS is several serial requests of tens of milliseconds each; here they take about a millisecond. Variants that make more serial metadata and catalog requests per commit (B publishes Iceberg metadata after every Paimon commit, C commits through Polaris) will look relatively worse on cloud storage. The commit times here are a lower bound.
- **Polaris uses in-memory persistence.** A Polaris with a database behind it adds latency to every commit request.
- **Versions.** Paimon 2.1.1, Iceberg 1.12.0, Flink 2.2.2, Polaris 1.9.1. Paimon's Iceberg compatibility and Iceberg's Flink sink both change between releases.
- **B publishes through the Polaris REST catalog.** Paimon can also write Iceberg metadata beside the table (`metadata.iceberg.storage = table-location`), with a different cost profile; not measured.
- **Fixed choices that matter:** Paimon bucket count, Iceberg unpartitioned tables, parallelism 2, one Kafka partition per table, uniform key choice. Nobody tuned either side for this benchmark.
- **Verification uses aggregates**, not a row-by-row diff. A wrong value is detected; two errors that cancel out in every aggregate would not be.
- **Visibility has 2 s resolution** and is measured with DuckDB 1.5.6 as the Iceberg reader. Another engine may cache metadata differently.


## Reproduce

Requirements: Linux (arm64 or amd64), Docker or rootless Podman with a compose implementation, [uv](https://docs.astral.sh/uv/), about 6 GB of free RAM for the change-stream steps (the stack is capped at 5 GiB), about 8 GB for the bulk steps (4 GB task manager), and 40 GB of free disk. Python and all tools are pinned by `uv.lock`.

The whole measurement plan is one declarative file, [`queue.toml`](queue.toml), run by one command that needs no supervision:

```sh
uv sync
uv run pib queue start      # detached: survives the terminal; log in results/queue.log
uv run pib queue status     # per step and configuration: valid/needed, attempts/cap, last outcome and reason
uv run pib queue stop       # SIGTERM: the runner brings the stack down and exits
uv run pib queue run        # the same in the foreground
uv run pib report           # CSV, charts and tables under results/ from the stored runs
uv run pytest               # unit tests (no stack needed)
```

The queue brings the stack up with each step's settings (and recreates it when a step needs other ones), warms it up, runs every missing repetition, and brings the stack down with its volumes at the end (`data/` is kept). It is resumable: state is on disk, a repetition counts as done when its run file exists and the frozen validity rule accepts it, stored runs the rule rejects are set aside at start and repeated, and each configuration has an attempt cap (2 x the repetitions it needs). When the host gate gives up (20 minutes) the queue waits and tries the same run again, up to an overall deadline (`deadline_hours` in `queue.toml`). It can be started by hand, also overnight; a second runner refuses to start while one is active.

Single runs, for development: `pib up [--tm-mem 4096m] [--stack-swap]`, `pib bulk --sf 1`, `pib stream sweep|catchup ...`, `pib interop --duckdb 2.0.1`, `pib down -v`.

With Podman and no `docker` binary, the harness uses the Podman socket and a standalone `docker-compose` binary (`src/pib/stack.py`). Every run is a JSON file under `results/runs/` with its full environment record. All credentials in `compose.yaml` and `src/pib/config.py` are throwaway local defaults for a stack bound to 127.0.0.1; they are not secrets and must not be reused.


## License

MIT, see [LICENSE](LICENSE).
