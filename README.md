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

RESULTS_TLDR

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


RESULTS_SECTION

INTERPRETATION_SECTION

## Interoperability findings

INTEROP_SECTION

## Threats to validity

- **One laptop, shared.** Other sessions compiled code and ran containers during the measurements. Runs taken under memory pressure were discarded and repeated (see `results/invalid/`), but the remaining runs still share CPU, disk and memory with other work. Look at the spread, not only the median. The host also runs `earlyoom` configured to prefer killing `java`; once, when swap ran out during a read-back, it stopped this stack's task manager and Kafka, and that run was discarded (`results/invalid/`).
- **arm64 laptop, 10 cores, 14 GiB.** Absolute numbers will differ on x86 servers.
- **Small scale.** SF1 and SF2 for the comparison (SF3 once per variant), SF0.1 and SF1 for the change stream. The change-stream results at SF0.1 (150,000 events at 500 events/s, a 2 GB task manager) are a small-scale result: they show how the variants behave relative to each other on this setup, not what they cost at production volume. Compaction backlogs, manifest growth and memory needs at production scale are not covered.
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
