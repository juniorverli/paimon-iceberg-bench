"""Scenario orchestration. Phase 1: bulk write of TPC-H. Phase 2: change-stream write (see stream.py)."""

from __future__ import annotations

import json
import re
import time
from pathlib import Path

from . import catalog, config, datagen, env, flink, flinkmetrics, logparse, oracle, readers, s3util, sqlgen
from .config import RunSpec


def log(msg: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


# ------------------------------------------------------------------ lifecycle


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
        res[t] = {"ok": ok, "detail": msg, "count": str(got[t][0][0]) if got[t] else None}
    res["all_ok"] = all(v["ok"] for v in res.values())
    return res


def verify(spec: RunSpec, exp: dict) -> dict:
    """Row counts and column aggregates per table, read back by Flink (Paimon/Iceberg connector) and DuckDB."""
    out = {}
    plan = {
        "A": [("flink-paimon", "paimon")],
        "B": [("duckdb", None), ("flink-paimon", "paimon")],
        "C": [("duckdb", None), ("flink-iceberg", "iceberg")],
    }[spec.variant]
    for name, via in plan:
        try:
            if name == "duckdb":
                rd = readers.DuckReader(spec)
                got = {t: readers.normalize(rd.query(oracle.fingerprint_sql(t))[0]) for t in config.TABLES}
            else:
                sets = readers.flink_fingerprints(
                    spec, via, [oracle.fingerprint_sql(t, "flink") for t in config.TABLES]
                )
                got = {t: readers.normalize(rows) for t, rows in zip(config.TABLES, sets, strict=True)}
            out[name] = _cmp(got, exp)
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
    clean_run(spec)
    t0 = time.time()
    flink.run_sql(f"ddl_{spec.run_id}", sqlgen.ddl_sql(spec))
    res["ddl_wall_s"] = time.time() - t0
    meter = env.CpuMeter().start()
    t_start = time.time()
    _, jobs = flink.run_sql(f"bulk_{spec.run_id}", sqlgen.insert_sql(spec, f"/data/{sf_dir.name}", tables))
    t_end = time.time()
    res["cpu"] = meter.stop()
    res["insert_wall_s"] = t_end - t_start
    per_table = {}
    for j in sorted(jobs, key=lambda j: j["start-time"]):
        m = re.match(r"insert-into_tgt\.\w+\.(\w+)", j["name"])
        if not m:
            continue
        summ = flinkmetrics.job_summary(j["jid"])
        per_table[m.group(1)] = summ
    res["tables"] = per_table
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
    res["interference"] = res["cpu"]["busy"] or env.busy(res["env"]["start"]) or env.busy(res["env"]["end"])
    if verify_result:
        log("verify")
        res["verify"] = verify(spec, expected_fingerprints(spec.sf))
    res["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / f"bulk-sf{spec.sf}-{spec.variant}-rep{rep}.json").write_text(
            json.dumps(res, indent=1, default=str)
        )
    log(
        f"  insert wall {res['insert_wall_s']:.1f}s, job sum {res['job_seconds_sum']:.1f}s, makespan {res['makespan_s']:.1f}s, "
        f"{res['layout_total']['files']} files / {res['layout_total']['bytes'] / 1e6:.0f} MB, interference={res['interference']}"
    )
    clean_run(spec)
    return res
