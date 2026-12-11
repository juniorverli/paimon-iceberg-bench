"""Phase 2: write a seeded change stream (updates, inserts, deletes) with Flink and measure the write path.

The stream file is generated once (datagen.generate_stream) and replayed into Kafka for every variant. Flink
reads Kafka and writes to Paimon (A, B) or Iceberg (C). Everything reported comes from Flink's REST API and
logs, Polaris' access log and the object store; nothing is read back except for the correctness check.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from . import (
    catalog,
    config,
    datagen,
    env,
    flink,
    flinkmetrics,
    kafkaio,
    logparse,
    maintenance,
    measure,
    s3util,
    scenarios,
    sqlgen,
)
from .config import RunSpec
from .scenarios import log


def _iceberg_view_probe(spec: RunSpec):
    """(iceberg current snapshot id, total-records in its summary) of orders, via Polaris; None if no table yet."""

    def probe():
        meta = catalog.load_table(spec.namespace, "orders")
        if meta is None:
            return None
        md = meta["metadata"]
        cur = md.get("current-snapshot-id")
        snap = next((s for s in md.get("snapshots", []) if s["snapshot-id"] == cur), None)
        total = int(snap["summary"].get("total-records", 0)) if snap else None
        return {"snapshot": cur, "snapshots": len(md.get("snapshots", [])), "total_records": total}

    return probe


def _paimon_probe(spec: RunSpec):
    prefix = f"{config.LAKE_PREFIX}/{spec.namespace}.db/orders/"
    seen = {"id": 0, "total": None, "n": 0}

    def probe():
        for s in s3util.paimon_snapshots_since(prefix, seen["id"]):
            seen["id"] = max(seen["id"], s["id"])
            seen["n"] += 1
            seen["total"] = s.get("totalRecordCount", seen["total"])
        return {"snapshot": seen["id"], "total_records": seen["total"]}

    return probe


def stream_run(
    spec: RunSpec,
    sp: datagen.StreamParams,
    mode: str = "live",
    rate: float = 500,
    n_events: int = 60_000,
    rep: int = 1,
    out_dir: Path | None = None,
    do_maintenance: bool = True,
) -> dict:
    """One run. mode 'live': replay at `rate` events/s. mode 'catchup': pre-fill Kafka, then time the drain."""
    run_tag = f"{spec.run_id}-{int(time.time())}"
    stream_dir = datagen.generate_stream(sp)
    sf_dir = datagen.generate_tpch(spec.sf)
    res: dict = {
        "phase": "stream", "spec": spec.__dict__, "run_id": spec.run_id, "mode": mode, "rep": rep,
        "stream": sp.__dict__, "rate": rate if mode == "live" else None, "n_events": n_events,
        "env": env.full(), "started": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }  # fmt: skip
    log(
        f"== stream {spec.run_id} sf={spec.sf} mode={mode} events={n_events} rate={rate if mode == 'live' else 'max'}"
    )
    flink.ensure_cluster()
    scenarios.clean_run(spec)
    flink.run_sql(f"ddl_{spec.run_id}", sqlgen.ddl_sql(spec))
    t0 = time.time()
    _, jobs = flink.run_sql(f"bulk_{spec.run_id}", sqlgen.insert_sql(spec, f"/data/{sf_dir.name}"))
    res["initial_load"] = {
        "wall_s": time.time() - t0,
        "job_seconds_sum": sum(j["duration"] for j in jobs) / 1000.0,
    }
    res["layout_after_load"] = scenarios.layout(spec)
    log(f"  initial load {res['initial_load']['wall_s']:.0f}s")

    kafkaio.create_topics(run_tag)
    rp = kafkaio.Replayer(stream_dir, run_tag, rate if mode == "live" else None, n_events)
    plan = rp.plan()
    res["kafka_records"] = plan
    meter = env.CpuMeter().start()
    t_stream = time.time()
    if mode == "catchup":
        rp.start()
        rp.join()
    _, sjobs = flink.run_sql(f"stream_{spec.run_id}", sqlgen.stream_sql(spec, run_tag, plan))
    jid = next(j["jid"] for j in sjobs if j["name"].startswith("pib-stream"))
    pollers: dict[str, measure.Poller] = {}
    sampler = None
    if mode == "live":
        sampler = measure.LayoutSampler(config.table_prefixes(spec), 10.0).start()
        pollers["paimon"] = (
            measure.Poller(_paimon_probe(spec), 2.0, "paimon").start() if spec.is_paimon else None
        )
        pollers["iceberg_view"] = (
            measure.Poller(_iceberg_view_probe(spec), 2.0, "iceberg").start() if spec.variant != "A" else None
        )
        rp.start()
        rp.join()
        log(f"replay done ({rp.sent} events)")
    t_replay_end = time.time()
    final = flink.wait_job(jid, ("FINISHED",), timeout=7200)
    t_done = time.time()
    res["cpu"] = meter.stop()
    for p in pollers.values():
        if p:
            p.stop()
    res["layout_series"] = sampler.stop() if sampler else []
    summ = flinkmetrics.job_summary(jid)
    res["job"] = summ
    res["checkpoints"] = flinkmetrics.checkpoint_history(jid)
    res["throughput"] = {
        "job_duration_s": final["duration"] / 1000.0,
        "events": n_events,
        "events_per_s": n_events / (final["duration"] / 1000.0),
        "drain_after_replay_s": (t_done - t_replay_end) if mode == "live" else None,
    }
    log(f"  stream job {res['throughput']}")
    time.sleep(1)
    commits = logparse.flink_commit_events(t_stream - 2)
    polaris = logparse.polaris_commit_events(spec.namespace, t_stream - 2)
    paimon_commits = [c for c in commits if c["type"] == "paimon_commit"]
    res["commits"] = (
        logparse.pair_paimon_publish(paimon_commits, polaris) if spec.variant == "B" else paimon_commits
    ) + [c for c in commits if c["type"] != "paimon_commit"]
    res["polaris"] = [{k: v for k, v in p.items() if not k.startswith("_")} for p in polaris]
    res["views"] = {k: [{"t": t, **v} for t, v in p.samples if v] for k, p in pollers.items() if p}
    res["layout_after_stream"] = scenarios.layout(spec)
    res["layout_after_stream_total"] = scenarios.totals(res["layout_after_stream"])
    res["layout_by_table_after_stream"] = {
        t: v for t, v in scenarios.layout_by_table(spec).items() if t in config.STREAMED_TABLES
    }
    if spec.is_paimon:
        res["paimon_snapshots"] = {
            t: len(s3util.paimon_snapshots(f"{config.LAKE_PREFIX}/{spec.namespace}.db/{t}/"))
            for t in config.STREAMED_TABLES
        }
    else:
        res["iceberg_snapshots"] = {
            t: len(
                (catalog.load_table(spec.namespace, t) or {"metadata": {}})["metadata"].get("snapshots", [])
            )
            for t in config.STREAMED_TABLES
        }
    res["env"]["end"] = env.snapshot()
    res["interference"] = res["cpu"]["busy"] or env.busy(res["env"]["start"]) or env.busy(res["env"]["end"])

    exp = scenarios.expected_fingerprints(spec.sf, stream_dir, n_events)
    log("verify (before maintenance)")
    res["verify_before_maintenance"] = scenarios.verify(spec, exp)
    if do_maintenance:
        log("maintenance")
        res["maintenance"] = maintenance.run(spec)
        res["layout_after_maintenance"] = scenarios.layout(spec)
        res["layout_after_maintenance_total"] = scenarios.totals(res["layout_after_maintenance"])
        log("verify (after maintenance)")
        res["verify_after_maintenance"] = scenarios.verify(spec, exp)
    res["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        name = f"stream-{mode}-sf{spec.sf}-{spec.run_id}-rep{rep}.json"
        (out_dir / name).write_text(json.dumps(res, indent=1, default=str))
    kafkaio.delete_topics(run_tag)
    scenarios.clean_run(spec)
    return res
