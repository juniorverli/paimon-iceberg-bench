"""Phase 2: write a seeded change stream (updates, inserts, deletes) with Flink and measure the write path.

The stream file is generated once (datagen.generate_stream) and replayed into Kafka for every variant, so all
variants get byte-identical input. Flink reads Kafka and writes to Paimon (A, B) or Iceberg (C). What is
reported comes from Flink's REST API and logs, Polaris' access log, table metadata and the object store.

Two modes:
  catchup  Kafka is filled first, then the job drains it as fast as it can: sustained write throughput.
  live     events are replayed at a fixed rate for a fixed time while the job runs with a given checkpoint
           interval: commit cost, checkpoint duration, files and snapshots, and visibility (below).

Visibility (live mode). A marker row (orders, key MARKER_BASE, o_custkey = sequence number) is upserted every
`marker_every_s` seconds, in the same Kafka topic as the orders changes and for every variant. For B and C a
probe asks Polaris for the table's current metadata and reads the marker with DuckDB every `probe_every_s`
seconds: the time from a marker's Kafka timestamp to the first probe that sees it is how long a change takes to
become visible to an Iceberg reader. For A (and as a cross-check for all) the commit lag is taken from the
table metadata: snapshot commit time minus the trigger time of the checkpoint it commits.
Marker rows are excluded from the correctness check.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

import duckdb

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
    stack,
    validity,
)
from .config import RunSpec
from .scenarios import log


class MarkerProbe:
    """Reads the newest marker sequence number visible to an Iceberg reader (DuckDB through Polaris)."""

    def __init__(self, spec: RunSpec):
        self.spec = spec
        self.con = duckdb.connect()
        self.con.execute("SET memory_limit='512MB'; SET threads=1;")
        self.con.execute("INSTALL iceberg; LOAD iceberg; INSTALL httpfs; LOAD httpfs;")
        self.con.execute(
            f"CREATE SECRET pib_s3 (TYPE S3, KEY_ID '{config.S3_ACCESS_KEY}', SECRET '{config.S3_SECRET_KEY}', "
            f"ENDPOINT '{config.S3_ENDPOINT.removeprefix('http://')}', URL_STYLE 'path', USE_SSL false, "
            "REGION 'us-east-1')"
        )
        self.last_location = None
        self.last_seq = 0

    def __call__(self) -> dict | None:
        meta = catalog.load_table(self.spec.namespace, "orders")
        if meta is None:
            return None
        loc = meta["metadata-location"]
        if loc != self.last_location:  # the visible state can only change with a new metadata file
            row = self.con.execute(
                f"SELECT max(o_custkey) FROM iceberg_scan('{loc}') WHERE o_orderkey = {config.MARKER_BASE}"
            ).fetchone()
            self.last_seq = int(row[0]) if row and row[0] is not None else 0
            self.last_location = loc
        return {"seq": self.last_seq, "snapshot": meta["metadata"].get("current-snapshot-id")}


def marker_lags(markers: list[tuple[int, int]], samples: list[tuple[int, dict]]) -> dict:
    """Per marker: ms from its Kafka timestamp to the first probe sample that shows it (or a newer one)."""
    seen = [(t, v["seq"]) for t, v in samples if v]
    lags, missing = [], 0
    for seq, ts in markers:
        t = next((t for t, s in seen if s >= seq and t >= ts), None)
        if t is None:
            missing += 1
        else:
            lags.append(t - ts)
    final = None
    if markers:
        seq, ts = markers[-1]
        t = next((t for t, s in seen if s >= seq and t >= ts), None)
        final = (t - ts) if t is not None else None
    return {
        "lags_ms": lags,
        "not_visible": missing,
        "markers": len(markers),
        "summary": measure.summarize(lags),
        # the last marker follows the last event: its lag is the time until the reader sees the final state
        "final_marker_lag_ms": final,
    }


def checkpoint_triggers(history: list[dict]) -> dict[int, int]:
    return {h["id"]: h["trigger_ms"] for h in history}


def paimon_commit_lags(snapshots: list[dict], triggers: dict[int, int]) -> list[dict]:
    """Paimon snapshots with their lag behind the checkpoint they commit (commitIdentifier = checkpoint id)."""
    out = []
    for s in snapshots:
        trig = triggers.get(s.get("commitIdentifier"))
        out.append({**s, "lag_ms": (s["timeMillis"] - trig) if trig else None})
    return out


def iceberg_snapshot_rows(meta: dict | None, triggers: dict[int, int]) -> list[dict]:
    """Iceberg snapshots with their summary and, for Flink commits, the lag behind their checkpoint."""
    if not meta:
        return []
    out = []
    for s in meta["metadata"].get("snapshots", []):
        summ = s.get("summary", {})
        cp = summ.get("flink.max-committed-checkpoint-id")
        trig = triggers.get(int(cp)) if cp and cp.lstrip("-").isdigit() else None
        out.append(
            {
                "id": s["snapshot-id"],
                "t_ms": s["timestamp-ms"],
                "operation": summ.get("operation"),
                "checkpoint": int(cp) if cp and cp.lstrip("-").isdigit() else None,
                "lag_ms": (s["timestamp-ms"] - trig) if trig else None,
                **{
                    k: int(summ[k])
                    for k in (
                        "added-data-files",
                        "added-delete-files",
                        "added-records",
                        "total-data-files",
                        "total-delete-files",
                        "total-equality-deletes",
                        "total-position-deletes",
                        "total-records",
                        "total-files-size",
                    )
                    if k in summ and str(summ[k]).isdigit()
                },
            }
        )
    return out


def stream_run(
    spec: RunSpec,
    sp: datagen.StreamParams,
    mode: str = "live",
    rate: float = 500,
    n_events: int = 60_000,
    rep: int = 1,
    out_dir: Path | None = None,
    do_maintenance: bool = False,
    marker_every_s: float = 2.0,
    probe_every_s: float = 2.0,
) -> dict:
    """One run. mode 'live': replay at `rate` events/s. mode 'catchup': pre-fill Kafka, then time the drain."""
    run_tag = f"{spec.run_id}-{int(time.time())}"
    stream_dir = datagen.generate_stream(sp)
    sf_dir = datagen.generate_tpch(spec.sf)
    res: dict = {
        "phase": "stream", "spec": spec.__dict__, "run_id": spec.run_id, "mode": mode, "rep": rep,
        "stream": sp.__dict__, "stream_id": sp.stream_id, "rate": rate if mode == "live" else None,
        "n_events": n_events, "env": env.full(), "started": time.strftime("%Y-%m-%dT%H:%M:%S"),
    }  # fmt: skip
    log(
        f"== stream {spec.run_id} sf={spec.sf} mode={mode} events={n_events} rate={rate if mode == 'live' else 'max'}"
    )
    flink.ensure_cluster()
    res["memory_gate"] = scenarios.memory_gate()
    # fail fast: a container of the stack that stops (e.g. OOM-killed by its own limit) aborts the run at once
    watch = env.StackWatch().start()
    try:
        res["flink_tm"] = flinkmetrics.tm_memory_config()
        res["env"]["start"] = env.snapshot()
        res["input"] = scenarios.input_record(spec.sf, stream_dir)
        res["catalog_start"] = scenarios.catalog_start(spec)
        scenarios.clean_run(spec)
        flink.run_sql(f"ddl_{spec.run_id}", sqlgen.ddl_sql(spec))
        t0 = time.time()
        _, jobs = flink.run_sql(f"load_{spec.run_id}", sqlgen.insert_sql(spec, f"/data/{sf_dir.name}"))
        res["initial_load"] = {
            "wall_s": time.time() - t0,
            "job_seconds_sum": sum(j["duration"] for j in jobs) / 1000.0,
        }
        res["layout_after_load"] = scenarios.layout(spec)
        log(f"  initial load {res['initial_load']['wall_s']:.0f}s")

        kafkaio.create_topics(run_tag)
        live = mode == "live"
        rp = kafkaio.Replayer(
            stream_dir,
            run_tag,
            rate if live else None,
            n_events,
            marker_every_s=marker_every_s if live else None,
        )
        plan = rp.plan()
        res["kafka_records"] = plan
        if not live:
            rp.start()
            rp.join(timeout=1800, check=watch.check)
            log(f"  kafka pre-filled ({rp.sent} events)")
        meter = env.CpuMeter().start()
        swap0 = env.swap_pages()
        t_stream = time.time()
        _, sjobs = flink.run_sql(f"stream_{spec.run_id}", sqlgen.stream_sql(spec, run_tag, plan))
        jid = next(j["jid"] for j in sjobs if j["name"].startswith("pib-stream"))
        probe = None
        if live:
            flink.wait_job(jid, ("RUNNING",), timeout=120, check=watch.check)
            if spec.variant != "A":
                probe = measure.Poller(MarkerProbe(spec), probe_every_s, "marker").start()
            rp.start()
            rp.join(timeout=n_events / rate + 300, check=watch.check)
            log(f"  replay done ({rp.sent} events, {len(rp.markers)} markers)")
        t_replay_end = time.time()
        final = flink.wait_job(jid, ("FINISHED",), timeout=900 if live else 3600, check=watch.check)
        t_done = time.time()
        if probe:
            time.sleep(probe_every_s * 2)  # catch the final commit
            probe.stop()
        res["cpu"] = meter.stop()
        res["swap_during_stream"] = scenarios.swap_delta(swap0, env.swap_pages())
        res["job"] = flinkmetrics.job_summary(jid)
        res["checkpoints"] = flinkmetrics.checkpoint_history(jid)
        res["replay_end_ms"] = int(t_replay_end * 1000)
        res["throughput"] = {
            "job_duration_s": final["duration"] / 1000.0,
            "events": n_events,
            "events_per_s": n_events / (final["duration"] / 1000.0),
            "drain_after_replay_s": (t_done - t_replay_end) if live else None,
        }
        log(f"  stream job {res['throughput']}")
        time.sleep(1)
        # the log query has 1 s granularity: drop events of the initial load that precede the streaming job
        commits = [c for c in logparse.flink_commit_events(t_stream - 2) if c["t"] >= t_stream]
        polaris = [
            p for p in logparse.polaris_commit_events(spec.namespace, t_stream - 2) if p["t"] >= t_stream
        ]
        paimon_commits = [c for c in commits if c["type"] == "paimon_commit"]
        res["commits"] = (
            logparse.pair_paimon_publish(paimon_commits, polaris) if spec.variant == "B" else paimon_commits
        ) + [c for c in commits if c["type"] != "paimon_commit"]
        res["polaris"] = [{k: v for k, v in p.items() if not k.startswith("_")} for p in polaris]

        triggers = checkpoint_triggers(res["checkpoints"]["history"])
        res["snapshots"] = {}
        for t in config.STREAMED_TABLES:
            entry: dict = {}
            if spec.is_paimon:
                snaps = s3util.paimon_snapshots(f"{config.LAKE_PREFIX}/{spec.namespace}.db/{t}/")
                entry["paimon"] = paimon_commit_lags(
                    [s for s in snaps if s["timeMillis"] >= t_stream * 1000], triggers
                )
                entry["paimon_total"] = len(snaps)
            if spec.variant != "A":
                entry["iceberg"] = [
                    s for s in iceberg_snapshot_rows(catalog.load_table(spec.namespace, t), triggers)
                    if s["t_ms"] >= t_stream * 1000
                ]  # fmt: skip
            res["snapshots"][t] = entry
        if live:
            res["markers"] = rp.markers
            if probe:
                res["visibility"] = marker_lags(rp.markers, probe.samples)
                res["visibility"]["probe_errors"] = probe.errors[:20]
                res["visibility"]["probe_samples"] = [(t, v["seq"]) for t, v in probe.samples if v]
        # the topics must hold exactly what the replayer sent, in the same order
        sent = {tp: h.hexdigest() for tp, h in rp.digests.items()}
        res["kafka_check"] = {"sent": sent, "read": kafkaio.topic_digests(run_tag, plan)}
        res["kafka_check"]["ok"] = res["kafka_check"]["sent"] == res["kafka_check"]["read"]
        if not res["kafka_check"]["ok"]:
            log("  KAFKA CONTENT/ORDER MISMATCH")
        res["layout_after_stream"] = scenarios.layout(spec)
        res["layout_after_stream_total"] = scenarios.totals(res["layout_after_stream"])
        res["layout_by_table_after_stream"] = {
            t: v for t, v in scenarios.layout_by_table(spec).items() if t in config.STREAMED_TABLES
        }
        res["small_data_files"] = {
            role: s3util.small_data_files(prefix) for role, prefix in config.table_prefixes(spec).items()
        }
        res["env"]["end"] = env.snapshot()
        res["validity"] = validity.judge(res)
        res["interference"] = not res["validity"]["valid"]

        exp = scenarios.expected_fingerprints(spec.sf, stream_dir, n_events)
        log("verify")
        # Correctness is judged on the writer's own table (Paimon for A and B, Iceberg for C), read by Flink and, for C,
        # also by DuckDB. B's Iceberg view is checked separately: it only shows compacted data, so with
        # full-compaction.delta-commits > 1 it may legitimately lag behind the final state.
        plan = {
            "A": [("flink-paimon", "paimon")],
            "B": [("flink-paimon", "paimon")],
            "C": scenarios.VERIFY_PLAN["C"],
        }
        res["verify"] = scenarios.verify(spec, exp, plan[spec.variant])
        if spec.variant == "B":
            res["iceberg_view_check"] = scenarios.verify(spec, exp, [("duckdb", None)])
    except Exception as exc:
        res["stack_watch"] = watch.stop()
        res["error"] = f"{type(exc).__name__}: {str(exc)[:2000]}"
        res["env"]["end"] = env.snapshot()
        if out_dir:
            out_dir.mkdir(parents=True, exist_ok=True)
            (out_dir / f"{run_name(mode, spec, rep)}-FAILED.json").write_text(
                json.dumps(res, indent=1, default=str)
            )
        raise
    res["stack_watch"] = watch.stop()
    if do_maintenance:
        # Stay inside the stack's memory budget: maintenance needs neither Kafka nor, for C (Spark), Flink.
        # A and B maintain with Flink (Paimon procedures), C with Spark (Iceberg procedures).
        stopped = ["kafka"] + (["flink-taskmanager", "flink-jobmanager"] if spec.variant == "C" else [])
        log(f"maintenance (stopping {stopped} first)")
        stack.compose("stop", *stopped, capture=True)
        res["maintenance_stack"] = {"stopped": stopped, "memory": env.stack_memory()}
        try:
            res["maintenance"] = maintenance.run(spec)
        finally:
            stack.compose(
                "up", "-d", "--wait", "kafka", "flink-jobmanager", "flink-taskmanager", capture=True
            )
            flink.ensure_cluster()
        res["layout_after_maintenance"] = scenarios.layout(spec)
        res["layout_after_maintenance_total"] = scenarios.totals(res["layout_after_maintenance"])
        log("verify (after maintenance)")
        res["verify_after_maintenance"] = scenarios.verify(spec, exp)
    res["finished"] = time.strftime("%Y-%m-%dT%H:%M:%S")
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / f"{run_name(mode, spec, rep)}.json").write_text(json.dumps(res, indent=1, default=str))
    kafkaio.delete_topics(run_tag)
    scenarios.clean_run(spec)
    return res


def run_name(mode: str, spec: RunSpec, rep: int) -> str:
    return f"stream-{mode}-sf{spec.sf}-{spec.run_id}-rep{rep}"
