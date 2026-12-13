"""Scenario orchestration. Phase 1: bulk write of TPC-H. Phase 2: change-stream write (see stream.py)."""

from __future__ import annotations

import json
import multiprocessing
import re
import subprocess
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from . import (
    catalog,
    config,
    datagen,
    env,
    flink,
    flinkmetrics,
    logparse,
    measure,
    oracle,
    readers,
    s3util,
    sqlgen,
    validity,
)
from .config import RunSpec

# Host memory that must stay free on top of what the task manager can still grow into.
MEM_MARGIN_MB = int(__import__("os").environ.get("PIB_MEM_MARGIN_MB", "1000"))


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ------------------------------------------------------------------ lifecycle


def memory_gate() -> dict:
    """Wait until the host has room for the task manager to reach its configured size plus a margin.

    The task manager JVM touches its heap lazily, so a fresh one uses far less than its configured process size.
    need = configured TM process size - current TM container memory + MEM_MARGIN_MB.
    """
    restarted = None
    jvms = [f"{config.COMPOSE_PROJECT}-flink-jobmanager-1", f"{config.COMPOSE_PROJECT}-flink-taskmanager-1"]
    held = {c: round(env.container_swap_mb(c)) for c in jvms}
    if sum(held.values()) > 300:
        # Idle Flink JVMs of this project get paged out while other work runs on the host; a run that starts on
        # them pays swap-ins inside its measured window. Restart them; the untimed initial load warms them up.
        log(f"restarting Flink JVMs holding {held} MB swap")
        subprocess.run([config.CONTAINER_CLI, "restart", *jvms], capture_output=True)
        time.sleep(5)
        flink.ensure_cluster()
        restarted = {"swap_held_mb": held}
    stack_mem = env.stack_memory()
    cfg = flinkmetrics.tm_memory_config()
    configured = sum(c.get("totalProcessMemory", 0) for c in cfg) / 2**20
    current = env.container_mem_mb(f"{config.COMPOSE_PROJECT}-flink-taskmanager-1") or 0.0
    need = int(max(0.0, configured - current) + MEM_MARGIN_MB)
    rec = env.wait_for_memory(need)
    rec.update(
        {
            "tm_configured_mb": round(configured),
            "tm_current_mb": round(current),
            "flink_restarted": restarted,
            "stack_memory": stack_mem,
        }
    )
    return rec


def input_record(sf: float, stream_dir: Path | None = None) -> dict:
    """What the run read: TPC-H generator stamp and file sizes, and the change-stream parameters and hash."""
    import hashlib

    d = datagen.sf_dir(sf)
    rec = {
        "tpch": (d / "DONE").read_text().strip() if (d / "DONE").exists() else None,
        "csv_bytes": {p.stem: p.stat().st_size for p in sorted((d / "csv").glob("*.csv"))},
    }
    if stream_dir:
        h = hashlib.sha256()
        with open(stream_dir / "events.jsonl", "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        rec["stream_events_sha256"] = h.hexdigest()
        rec["stream_params"] = json.loads((stream_dir / "params.json").read_text())
    return rec


def catalog_start(spec: RunSpec) -> dict:
    """State of the run's namespace before it is cleaned (it must not exist after a previous clean run)."""
    exists = catalog.namespace_exists(spec.namespace)
    leftovers = sum(len(s3util.list_objects(p)) for p in config.table_prefixes(spec).values())
    return {"namespace_existed": exists, "tables": catalog.list_tables(spec.namespace) if exists else [],
            "objects_under_prefixes": leftovers}  # fmt: skip


def heap_poller(interval: float = 1.0) -> measure.Poller:
    return measure.Poller(flinkmetrics.tm_heap, interval, "tm_heap").start()


def heap_summary(p: measure.Poller, jobs: dict[str, dict] | None = None) -> dict:
    """Peak task-manager heap overall and per job window (MB)."""
    samples = [(t, v["used"]) for t, v in p.samples if v]
    out = {
        "peak_used_mb": max((u for _, u in samples), default=0) / 2**20,
        "max_mb": max((v["max"] for _, v in p.samples if v), default=0) / 2**20,
        "samples": [(t, round(u / 2**20)) for t, u in samples],
    }
    if jobs:
        out["peak_used_mb_by_table"] = {
            t: max((u for ts, u in samples if j["start_ms"] <= ts <= j["end_ms"]), default=0) / 2**20
            for t, j in jobs.items()
        }
    return out


def swap_delta(before: dict, after: dict) -> dict:
    return {k: after.get(k, 0) - before.get(k, 0) for k in ("pswpin", "pswpout")}


def clean_run(spec: RunSpec) -> None:
    catalog.drop_namespace(spec.namespace)
    for prefix in config.table_prefixes(spec).values():
        s3util.delete_prefix(prefix)


def layout(spec: RunSpec) -> dict:
    """{role: {kind: {files, bytes}}} for the whole run (all tables)."""
    return {role: s3util.layout(prefix) for role, prefix in config.table_prefixes(spec).items()}


def layout_by_table(spec: RunSpec) -> dict:
    """{table: {kind: {files, bytes}}} summing the Paimon/Iceberg directories of each table."""
    out: dict[str, dict] = {}
    for t in config.TABLES:
        agg: dict[str, dict[str, int]] = {}
        for prefix in config.table_prefixes(spec).values():
            for kind, v in s3util.layout(prefix, t).items():
                a = agg.setdefault(kind, {"files": 0, "bytes": 0})
                a["files"] += v["files"]
                a["bytes"] += v["bytes"]
        out[t] = agg
    return out


def totals(lay: dict) -> dict:
    tot = {"files": 0, "bytes": 0}
    for roles in lay.values():
        for v in roles.values():
            tot["files"] += v["files"]
            tot["bytes"] += v["bytes"]
    return tot


# ------------------------------------------------------------------ verification


def expected_fingerprints(sf: float, stream_dir: Path | None = None, n_events: int = 0) -> dict:
    """Fingerprints of the oracle state: initial TPC-H tables, plus the first n_events applied if given."""
    con = oracle.build(sf, stream_dir, n_events) if stream_dir else oracle.build_base(sf, materialize=False)
    return {t: readers.normalize(con.execute(oracle.fingerprint_sql(t)).fetchall()) for t in config.TABLES}


def _cmp(got: dict, exp: dict) -> dict:
    res = {}
    for t in config.TABLES:
        ok, msg = readers.rows_equal(got[t], exp[t])
        res[t] = {
            "ok": ok,
            "detail": msg,
            "count": str(got[t][0][0]) if got[t] else None,
            # the checksum itself, so runs of different variants can be compared with each other
            "fingerprint": [str(x) for x in got[t][0]] if got[t] else None,
        }
    res["all_ok"] = all(v["ok"] for v in res.values())
    return res


DUCK_VERIFY_NEED_MB = 3000

VERIFY_PLAN = {
    "A": [("flink-paimon", "paimon")],
    "B": [("duckdb", None), ("flink-paimon", "paimon")],
    "C": [("flink-iceberg", "iceberg"), ("duckdb", None)],
}


def verify(spec: RunSpec, exp: dict, plan: list[tuple[str, str | None]] | None = None) -> dict:
    """Row counts and column aggregates per table, read back by Flink (Paimon/Iceberg connector) and DuckDB."""
    out = {}
    plan = plan or VERIFY_PLAN[spec.variant]
    for name, via in plan:
        try:
            if name == "duckdb":
                sqls = {t: oracle.fingerprint_sql(t) for t in config.TABLES}
                # DuckDB applying many Iceberg equality-delete files can take GBs (4 GB RSS seen at SF0.1 after a
                # 10 s-checkpoint stream). The host's earlyoom sends SIGTERM to java first when memory runs out,
                # which would take the task manager down, so the read waits for room like a timed run does.
                gate = env.wait_for_memory(DUCK_VERIFY_NEED_MB)
                t0 = time.perf_counter()
                with ProcessPoolExecutor(1, mp_context=multiprocessing.get_context("spawn")) as pool:
                    rows, secs = pool.submit(readers.duck_fingerprints, spec, sqls).result(timeout=1800)
                got = {t: readers.normalize(rows[t]) for t in config.TABLES}
                read_s = {t: round(v, 2) for t, v in secs.items()}
                read_s["wall_with_startup"] = round(time.perf_counter() - t0, 2)
            else:
                sets = readers.flink_fingerprints(
                    spec, via, [oracle.fingerprint_sql(t, "flink") for t in config.TABLES]
                )
                got = {t: readers.normalize(rows) for t, rows in zip(config.TABLES, sets, strict=True)}
            out[name] = _cmp(got, exp)
            if name == "duckdb":
                out[name]["read_s"] = read_s
                out[name]["host_gate"] = gate
        except Exception as exc:  # noqa: BLE001 - recorded as a finding
            out[name] = {"error": f"{type(exc).__name__}: {str(exc)[:500]}", "all_ok": False}
        log(f"  verify via {name}: {'ok' if out[name]['all_ok'] else 'MISMATCH/ERROR'}")
    out["all_ok"] = all(v["all_ok"] for v in out.values())
    return out


# ------------------------------------------------------------------ phase 1: bulk write


def bulk_run(
    spec: RunSpec,
    rep: int,
    out_dir: Path | None = None,
    verify_result: bool = True,
    tables: list[str] | None = None,
) -> dict:
    """Create the tables, then write all TPC-H tables with Flink batch jobs, one after another.

    Reported from Flink: per-job and per-vertex durations and record/byte counts (REST), commit durations
    (task-manager log), and Polaris request times (access log).
    """
    sf_dir = datagen.generate_tpch(spec.sf)
    res: dict = {
        "phase": "bulk",
        "spec": spec.__dict__,
        "run_id": spec.run_id,
        "rep": rep,
        "env": env.full(),
        "started": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }
    log(f"== bulk {spec.variant} sf={spec.sf} rep={rep}")
    flink.ensure_cluster()
    res["memory_gate"] = memory_gate() if rep > 0 else None  # rep 0 = untimed warm-up
    res["flink_tm"] = flinkmetrics.tm_memory_config()
    res["env"]["start"] = env.snapshot()  # after any wait for memory
    res["input"] = input_record(spec.sf)
    res["catalog_start"] = catalog_start(spec)
    clean_run(spec)
    t0 = time.time()
    flink.run_sql(f"ddl_{spec.run_id}", sqlgen.ddl_sql(spec))
    res["ddl_wall_s"] = time.time() - t0
    meter = env.CpuMeter().start()
    # evidence only: a stopped container makes the Flink job fail or time out
    watch = env.StackWatch().start()
    heap = heap_poller()
    swap0 = env.swap_pages()
    t_start = time.time()
    try:
        _, jobs = flink.run_sql(
            f"bulk_{spec.run_id}", sqlgen.insert_sql(spec, f"/data/{sf_dir.name}", tables)
        )
    except Exception as exc:
        heap.stop()
        res.update(
            error=f"{type(exc).__name__}: {str(exc)[-4000:]}",
            failed_after_s=time.time() - t_start,
            stack_watch=watch.stop(),
            tm_heap=heap_summary(heap),
            swap_during_insert=swap_delta(swap0, env.swap_pages()),
            env_end=env.snapshot(),
            tm_log_tail=logparse.container_logs(f"{config.COMPOSE_PROJECT}-flink-taskmanager-1", t_start)[
                -80:
            ],
        )
        if out_dir:
            out_dir.mkdir(parents=True, exist_ok=True)
            name = f"bulk-sf{spec.sf}-{spec.variant}{'' if spec.pk else '-nopk'}-rep{rep}-FAILED.json"
            (out_dir / name).write_text(json.dumps(res, indent=1, default=str))
        raise
    heap.stop()
    t_end = time.time()
    res["cpu"] = meter.stop()
    res["stack_watch"] = watch.stop()
    res["swap_during_insert"] = swap_delta(swap0, env.swap_pages())
    res["insert_wall_s"] = t_end - t_start
    per_table = {}
    for j in sorted(jobs, key=lambda j: j["start-time"]):
        m = re.match(r"insert-into_tgt\.\w+\.(\w+)", j["name"])
        if not m:
            continue
        summ = flinkmetrics.job_summary(j["jid"])
        per_table[m.group(1)] = summ
    res["tables"] = per_table
    res["tm_heap"] = heap_summary(heap, per_table)
    first = min(j["start_ms"] for j in per_table.values())
    last = max(j["end_ms"] for j in per_table.values())
    res["job_seconds_sum"] = sum(j["duration_ms"] for j in per_table.values()) / 1000.0
    res["makespan_s"] = (last - first) / 1000.0
    time.sleep(1)
    commits = logparse.flink_commit_events(t_start - 2)
    polaris = logparse.polaris_commit_events(spec.namespace, t_start - 2)
    res["commits"] = (
        logparse.pair_paimon_publish([c for c in commits if c["type"] == "paimon_commit"], polaris)
        if spec.variant == "B"
        else commits
    )
    if spec.variant == "B":
        res["commits"] += [c for c in commits if c["type"] != "paimon_commit"]
    res["polaris"] = [{k: v for k, v in p.items() if not k.startswith("_")} for p in polaris]
    res["layout"] = layout(spec)
    res["layout_by_table"] = layout_by_table(spec)
    res["layout_total"] = totals(res["layout"])
    res["env"]["end"] = env.snapshot()
    res["validity"] = validity.judge(res)
    res["interference"] = not res["validity"]["valid"]
    if verify_result:
        log("verify")
        res["verify"] = verify(spec, expected_fingerprints(spec.sf))
    res["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / f"bulk-sf{spec.sf}-{spec.variant}{'' if spec.pk else '-nopk'}-rep{rep}.json").write_text(
            json.dumps(res, indent=1, default=str)
        )
    log(
        f"  insert wall {res['insert_wall_s']:.1f}s, job sum {res['job_seconds_sum']:.1f}s, makespan {res['makespan_s']:.1f}s, "
        f"{res['layout_total']['files']} files / {res['layout_total']['bytes'] / 1e6:.0f} MB, interference={res['interference']}"
    )
    clean_run(spec)
    return res
