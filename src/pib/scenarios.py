"""Scenario orchestration for one run (one variant at one setting). See README, "Methodology"."""

from __future__ import annotations

import json
import os
import platform
import re
import statistics
import subprocess
import time
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path

from . import catalog, config, datagen, flink, kafkaio, measure, oracle, readers, s3util, sqlgen, stack
from .config import RunSpec
from .readers import DuckReader, TrinoReader

NUM = re.compile(r"^-?\d+(\.\d+)?$")


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ------------------------------------------------------------------ environment

def hardware() -> dict:
    cpu = ""
    try:
        cpu = next((ln.split(":", 1)[1].strip() for ln in open("/proc/cpuinfo") if ln.startswith(("model name", "Hardware"))), "")
    except OSError:
        pass
    mem = next((int(ln.split()[1]) // 1024 for ln in open("/proc/meminfo") if ln.startswith("MemTotal")), 0)
    return {"cpu": cpu or platform.processor(), "cores": os.cpu_count(), "mem_mb": mem, "kernel": platform.release(),
            "arch": platform.machine(), "python": platform.python_version()}


def environment(extra: dict | None = None) -> dict:
    return {"hardware": hardware(), "versions": config.VERSIONS, "foreign_containers": stack.foreign_containers(),
            "load_avg": os.getloadavg(), **(extra or {})}


# ------------------------------------------------------------------ lifecycle

def clean_run(spec: RunSpec) -> None:
    catalog.drop_namespace(spec.namespace)
    for prefix in config.table_prefixes(spec).values():
        s3util.delete_prefix(prefix)


def layout(spec: RunSpec) -> dict:
    return {role: s3util.layout(prefix) for role, prefix in config.table_prefixes(spec).items()}


def sum_roles(lay: dict) -> dict:
    tot = {"files": 0, "bytes": 0}
    for roles in lay.values():
        for v in roles.values():
            tot["files"] += v["files"]
            tot["bytes"] += v["bytes"]
    return tot


def table_stats(spec: RunSpec, table: str = "orders") -> dict:
    """Iceberg-side stats through Trino metadata tables (B and C): snapshots, manifests, data/delete files."""
    tr = TrinoReader(spec)
    q = lambda s: tr.query(s)[0]  # noqa: E731
    snaps = q(f'SELECT count(*) FROM "{table}$snapshots"')[0][0]
    mans = q(f'SELECT count(*), coalesce(sum(length), 0) FROM "{table}$manifests"')[0]
    files = q(f'SELECT content, count(*), sum(file_size_in_bytes), sum(record_count) FROM "{table}$files" GROUP BY content')
    kinds = {0: "data", 1: "position_delete", 2: "equality_delete"}
    out = {"snapshots": snaps, "manifests_current": mans[0], "manifest_bytes_current": int(mans[1])}
    for c, n, b, r in files:
        out[f"{kinds.get(c, c)}_files"], out[f"{kinds.get(c, c)}_bytes"], out[f"{kinds.get(c, c)}_records"] = n, int(b), int(r)
    return out


# ------------------------------------------------------------------ bulk load

def bulk_load(spec: RunSpec) -> dict:
    sf_in_container = f"/data/sf{str(spec.sf).replace('.', '_')}"
    t0 = time.time()
    _, jobs = flink.run_sql(f"bulk_{spec.run_id}", sqlgen.bulk_load_sql(spec, sf_in_container))
    wall = time.time() - t0
    rows = {t: int(TrinoReader(spec).query(f"SELECT count(*) FROM {t}")[0][0][0]) for t in ("orders", "lineitem")} if spec.variant != "A" else {}
    job_s = sum(j["duration"] for j in jobs) / 1000.0
    return {"wall_s": wall, "flink_job_seconds_sum": job_s, "jobs": len(jobs), "rows_visible": rows}


# ------------------------------------------------------------------ queries

def _to_cell(v: str):
    return Decimal(v) if NUM.match(v) else v


def run_reader_queries(spec: RunSpec, reader: str, reps: int, include_fingerprints: bool = False) -> dict:
    """Run the benchmark queries (and optionally table fingerprints) with one reader.

    Returns {"queries": {q: {"rows": normalized rows, "latency": {...}}}, "fingerprints": {table: row}}.
    """
    names = list(config.QUERIES)
    out: dict = {"queries": {}, "fingerprints": {}}
    if reader in ("trino", "duckdb"):
        rd = TrinoReader(spec) if reader == "trino" else DuckReader(spec)
        for q in names:
            sql = readers.load_query(q)
            rows, _ = rd.query(sql)  # warm-up, also the rows used for correctness
            times = [rd.query(sql)[1] for _ in range(reps)]
            out["queries"][q] = {"rows": readers.normalize(rows), "latency": readers.median_spread(times)}
        if include_fingerprints:
            for t in config.TABLES:
                out["fingerprints"][t] = readers.normalize(rd.query(oracle.fingerprint_sql(t))[0])
        return out
    via = "paimon" if reader == "flink-paimon" else "iceberg"
    res = readers.flink_run_queries(spec, via, names, reps=reps + 1)
    for q in names:
        durs = res[q]["durations_s"]
        out["queries"][q] = {"rows": [tuple(_to_cell(c) for c in r) for r in res[q]["rows"]],
                             "latency": readers.median_spread(durs[1:] or durs)}
    if include_fingerprints:
        fp = readers.flink_run_queries_raw(spec, via, [oracle.fingerprint_sql(t, 'flink') for t in config.TABLES])
        for t, rows in zip(config.TABLES, fp, strict=True):
            out["fingerprints"][t] = [tuple(_to_cell(c) for c in r) for r in rows]
    return out


def readers_for(spec: RunSpec) -> list[str]:
    if spec.variant == "A":
        return ["flink-paimon"]
    if spec.variant == "B":
        return ["trino", "duckdb", "flink-iceberg", "flink-paimon"]
    return ["trino", "duckdb", "flink-iceberg"]


def check_against_oracle(res: dict, con) -> dict:
    """Compare a reader's query results and fingerprints with the DuckDB oracle."""
    verdict = {"queries": {}, "fingerprints": {}}
    for q, v in res["queries"].items():
        exp = readers.normalize(con.execute(readers.load_query(q)).fetchall())
        ok, msg = readers.rows_equal(v["rows"], exp)
        verdict["queries"][q] = {"ok": ok, "detail": msg}
    for t, rows in res["fingerprints"].items():
        exp = readers.normalize(con.execute(oracle.fingerprint_sql(t)).fetchall())
        ok, msg = readers.rows_equal(rows, exp, tol=Decimal(0))
        verdict["fingerprints"][t] = {"ok": ok, "detail": msg}
    verdict["all_ok"] = all(x["ok"] for part in ("queries", "fingerprints") for x in verdict[part].values())
    return verdict


def evaluate(spec: RunSpec, con, reps: int, fingerprints: bool) -> dict:
    """Latency and correctness for every reader of this variant at the current table state."""
    out = {}
    for rdr in readers_for(spec):
        try:
            res = run_reader_queries(spec, rdr, reps, include_fingerprints=fingerprints)
            out[rdr] = {"latency": {q: v["latency"] for q, v in res["queries"].items()},
                        "correct": check_against_oracle(res, con)}
        except Exception as exc:  # noqa: BLE001 - recorded as a finding, the run continues
            out[rdr] = {"error": f"{type(exc).__name__}: {str(exc)[:600]}"}
        log(f"  reader {rdr}: " + ("error " + out[rdr]["error"][:120] if "error" in out[rdr]
                                   else f"correct={out[rdr]['correct']['all_ok']}"))
    return out


# ------------------------------------------------------------------ maintenance

def _proc(spec: RunSpec, proc: str, table: str, args: str) -> float:
    """Run a Paimon procedure with Flink; returns the Flink job duration in seconds (excludes sql-client JVM start-up)."""
    _, jobs = flink.run_sql(f"{proc}_{spec.run_id}_{table}", [*sqlgen.PREAMBLE, *sqlgen.paimon_proc(spec, proc, table, args)])
    return sum(j["duration"] for j in jobs) / 1000.0


def maintenance(spec: RunSpec) -> dict:
    """Compaction / snapshot expiry. Returns timings; layouts are captured by the caller."""
    out: dict = {}
    if spec.is_paimon:
        for t in config.STREAMED_TABLES:
            out[f"full_compaction_{t}_s"] = _proc(spec, "compact", t, "compact_strategy => 'full'")
        out["expire_snapshots_s"] = sum(_proc(spec, "expire_snapshots", t, "retain_max => 1, retain_min => 1") for t in config.STREAMED_TABLES)
        out["remove_orphan_files_s"] = sum(_proc(spec, "remove_orphan_files", t, f"older_than => '{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())}'")
                                           for t in config.STREAMED_TABLES)
        return out
    tr = TrinoReader(spec)
    for t in config.STREAMED_TABLES:
        t0 = time.time()
        try:
            tr.execute(f"ALTER TABLE {t} EXECUTE optimize")
            out[f"rewrite_data_files_{t}_s"] = time.time() - t0
        except Exception as exc:  # noqa: BLE001
            out[f"rewrite_data_files_{t}_error"] = str(exc)[:500]
    t0 = time.time()
    for t in config.STREAMED_TABLES:
        try:
            tr.execute(f"ALTER TABLE {t} EXECUTE expire_snapshots(retention_threshold => '0s')")
        except Exception as exc:  # noqa: BLE001
            out[f"expire_snapshots_{t}_error"] = str(exc)[:500]
    out["expire_snapshots_s"] = time.time() - t0
    t0 = time.time()
    for t in config.STREAMED_TABLES:
        try:
            tr.execute(f"ALTER TABLE {t} EXECUTE remove_orphan_files(retention_threshold => '0s')")
        except Exception as exc:  # noqa: BLE001
            out[f"remove_orphan_files_{t}_error"] = str(exc)[:500]
    out["remove_orphan_files_s"] = time.time() - t0
    return out


# ------------------------------------------------------------------ the run

def run(spec: RunSpec, sp: datagen.StreamParams, mode: str = "live", rate: float = 500, n_events: int = 60_000,
        reps: int = 3, out_dir: Path | None = None, do_maintenance: bool = True) -> dict:
    """One full run: bulk load, replay the change stream through Flink, then measure.

    mode "live":    replay at `rate` events/s with freshness probes and file-layout sampling.
    mode "catchup": pre-fill Kafka at full speed, then time how fast Flink drains it (throughput).
    """
    run_tag = f"{spec.run_id}-{int(time.time())}"
    stream_dir = datagen.generate_stream(sp)
    datagen.generate_tpch(spec.sf)
    res: dict = {"spec": asdict(spec), "run_id": spec.run_id, "mode": mode, "stream": asdict(sp), "rate": rate if mode == "live" else None,
                 "n_events": n_events, "started": time.strftime("%Y-%m-%dT%H:%M:%S"), "env": environment()}
    log(f"== {spec.run_id} sf={spec.sf} mode={mode} events={n_events} rate={rate if mode == 'live' else 'max'}")
    clean_run(spec)
    log("bulk load")
    res["bulk_load"] = bulk_load(spec)
    res["layout_after_load"] = layout(spec)
    log(f"  bulk {res['bulk_load']['wall_s']:.1f}s")

    kafkaio.create_topics(run_tag)
    rp = kafkaio.Replayer(stream_dir, run_tag, rate if mode == "live" else None, n_events)
    plan = rp.plan()
    res["kafka_records_planned"] = plan
    t_stream0 = time.time()
    if mode == "catchup":
        rp.start()
        rp.join()
    sql_out, jobs = flink.run_sql(f"stream_{spec.run_id}", sqlgen.stream_sql(spec, run_tag, plan))
    jid = next(j["jid"] for j in jobs if j["name"].startswith("pib-stream"))
    t_job0 = time.time()
    prefixes = config.table_prefixes(spec)
    orders_paimon = f"{config.LAKE_PREFIX}/{spec.namespace}.db/orders/"
    sampler = measure.LayoutSampler(prefixes).start() if mode == "live" else None
    pollers: dict[str, measure.Poller] = {}
    if mode == "live":
        if spec.is_paimon:
            pollers["paimon_watermark"] = measure.Poller(measure.paimon_watermark_probe(orders_paimon), 1.0, "wm").start()
        if spec.variant in ("B", "C"):
            tr = TrinoReader(spec)
            sel = f"SELECT o_custkey FROM orders WHERE o_orderkey = {config.MARKER_BASE}"
            pollers["trino"] = measure.Poller(lambda: (lambda r: r[0][0] if r else None)(tr.query(sel)[0]), 1.0, "trino").start()
            pollers["polaris_meta"] = measure.Poller(measure.iceberg_snapshot_probe(spec.namespace), 1.0, "meta").start()
        rp.start()
        rp.join()
        log(f"replay done: sent {rp.sent} events, {len(rp.markers)} markers")
    t_replay_end = time.time()
    final = flink.wait_job(jid, ("FINISHED",), timeout=3600)
    t_done = time.time()
    for p in pollers.values():
        p.stop()
    layout_rows = sampler.stop() if sampler else []
    res["stream_run"] = {
        "job_id": jid, "job_state": final["state"], "job_duration_s": final["duration"] / 1000.0,
        "drain_after_replay_s": t_done - t_replay_end if mode == "live" else None,
        "events": n_events, "wall_from_job_start_s": t_done - t_job0,
        "throughput_events_per_s": n_events / (final["duration"] / 1000.0) if mode == "catchup" else None,
    }
    log(f"stream finished: {res['stream_run']}")
    # checkpoint counts from the job
    cp = flink.checkpoint_summary(jid)
    res["checkpoints"] = cp

    if mode == "live":
        fresh = {}
        if "trino" in pollers:
            fresh["trino_data"] = measure.freshness(rp.markers, pollers["trino"].samples)
            fresh["trino_errors"] = len(pollers["trino"].errors)
        if "paimon_watermark" in pollers:
            fresh["paimon_snapshot"] = measure.freshness(
                rp.markers, measure.seq_from_watermark(rp.markers, pollers["paimon_watermark"].samples))
        if "polaris_meta" in pollers:
            app = measure.snapshot_appearances(pollers["polaris_meta"].samples)
            fresh["iceberg_snapshot_interval_s"] = measure.summarize([(b - a) / 1000 for a, b in zip(app, app[1:])])
            fresh["iceberg_snapshots_seen"] = len(app)
        res["freshness"] = fresh
        res["layout_series"] = layout_rows
        res["markers"] = rp.markers
    res["polaris_commits"] = summarize_commits(measure.polaris_commit_latencies(spec.namespace, t_stream0 - 5))
    res["layout_after_stream"] = layout(spec)
    res["layout_after_stream_total"] = sum_roles(res["layout_after_stream"])
    if spec.is_paimon:
        res["paimon_snapshots"] = {t: len(s3util.paimon_snapshots(f"{config.LAKE_PREFIX}/{spec.namespace}.db/{t}/"))
                                   for t in config.STREAMED_TABLES}
    if spec.variant in ("B", "C"):
        res["iceberg_stats_after_stream"] = {t: table_stats(spec, t) for t in config.STREAMED_TABLES}

    n_applied = n_events
    con = oracle.build(spec.sf, stream_dir, n_applied)
    log("evaluate before maintenance")
    res["before_maintenance"] = evaluate(spec, con, reps, fingerprints=True)
    if do_maintenance:
        log("maintenance")
        res["maintenance"] = maintenance(spec)
        res["layout_after_maintenance"] = layout(spec)
        res["layout_after_maintenance_total"] = sum_roles(res["layout_after_maintenance"])
        if spec.variant in ("B", "C"):
            res["iceberg_stats_after_maintenance"] = {t: table_stats(spec, t) for t in config.STREAMED_TABLES}
        log("evaluate after maintenance")
        res["after_maintenance"] = evaluate(spec, con, reps, fingerprints=True)
    res["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / f"{spec.run_id}-sf{spec.sf}-{mode}.json").write_text(json.dumps(res, indent=1, default=str))
    kafkaio.delete_topics(run_tag)
    return res


def summarize_commits(commits: list[dict]) -> dict:
    ok = [c["ms"] / 1000.0 for c in commits if c["status"] < 300]
    return {"count": len(commits), "failed": len(commits) - len(ok), **measure.summarize(ok)}
