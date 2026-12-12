import json
from pathlib import Path

import pytest

from pib import cli, config, report_stream, stream


def test_parse_config():
    assert cli.parse_config("B:fc5@10") == ("B", 5, 10)
    assert cli.parse_config("A:default@60") == ("A", None, 60)
    assert cli.parse_config("C@300") == ("C", None, 300)
    for bad in ("D@10", "B:x@10", "A"):
        with pytest.raises(ValueError):
            cli.parse_config(bad)


def test_marker_lags_take_first_sample_that_shows_the_marker():
    markers = [(1, 1000), (2, 3000), (3, 5000)]
    samples = [(1500, {"seq": 0}), (2500, {"seq": 1}), (6000, {"seq": 3}), (7000, None)]
    out = stream.marker_lags(markers, samples)
    assert out["lags_ms"] == [1500, 3000, 1000] and out["not_visible"] == 0
    out = stream.marker_lags(markers + [(4, 6500)], samples)
    assert out["not_visible"] == 1 and out["markers"] == 4


def test_commit_lags_pair_snapshots_with_checkpoint_triggers():
    trig = stream.checkpoint_triggers([{"id": 1, "trigger_ms": 1000}, {"id": 2, "trigger_ms": 11000}])
    snaps = [
        {"id": 5, "commitIdentifier": 1, "timeMillis": 1400, "commitKind": "APPEND"},
        {"id": 6, "commitIdentifier": 99, "timeMillis": 1500, "commitKind": "COMPACT"},
    ]
    assert [s["lag_ms"] for s in stream.paimon_commit_lags(snaps, trig)] == [400, None]
    meta = {
        "metadata": {
            "snapshots": [
                {
                    "snapshot-id": 7,
                    "timestamp-ms": 11250,
                    "summary": {
                        "operation": "overwrite",
                        "flink.max-committed-checkpoint-id": "2",
                        "total-data-files": "4",
                        "total-delete-files": "2",
                    },
                }
            ]
        }
    }
    (row,) = stream.iceberg_snapshot_rows(meta, trig)
    assert row["lag_ms"] == 250 and row["total-delete-files"] == 2 and row["checkpoint"] == 2
    assert stream.iceberg_snapshot_rows(None, trig) == []


def test_commit_durations_one_per_table_and_checkpoint():
    r = {
        "commits": [
            {"type": "paimon_commit", "table": "orders", "identifier": 1, "snapshot": 3, "duration_ms": 80.0},
            {
                "type": "paimon_commit",
                "table": "orders",
                "identifier": 1,
                "snapshot": 4,
                "duration_ms": 200.0,
            },
            {
                "type": "paimon_commit",
                "table": "lineitem",
                "identifier": 1,
                "snapshot": 3,
                "duration_ms": 90.0,
            },
            {"type": "iceberg_commit", "table": "orders", "checkpoint": 2, "duration_ms": 50.0},
        ]
    }
    assert sorted(report_stream.commit_durations(r)) == [50.0, 90.0, 200.0]


def _verify(counts: dict[str, int]) -> dict:
    return {
        "duckdb": {
            **{t: {"ok": True, "fingerprint": [str(counts.get(t, 1)), "5"]} for t in config.TABLES},
            "all_ok": True,
        },
        "all_ok": True,
    }


def fake_run(variant: str, rep: int, ck: int = 10, counts: dict | None = None, fc=None) -> dict:
    return {
        "mode": "live",
        "spec": {"variant": variant, "sf": 0.1, "fc_delta_commits": fc, "checkpoint_s": ck},
        "run_id": f"{variant.lower()}-c{ck}",
        "rep": rep,
        "stream": {"seed": 42},
        "stream_id": "s42",
        "n_events": 100,
        "rate": 10,
        "throughput": {"job_duration_s": 20.0, "events_per_s": 5.0, "drain_after_replay_s": 1.0},
        "checkpoints": {"history": [{"status": "COMPLETED", "e2e_ms": 100 + rep}]},
        "commits": [{"type": "iceberg_commit", "table": "orders", "checkpoint": 1, "duration_ms": 30.0}],
        "polaris": [{"type": "polaris_commit", "duration_ms": 12}],
        "snapshots": {
            "orders": {"iceberg": [{"lag_ms": 300, "total-data-files": 3, "total-delete-files": 1}]}
        },
        "visibility": {
            "summary": {"median": 4000, "p95": 9000, "max": 9500},
            "not_visible": 0,
            "markers": 10,
        },
        "layout_after_stream": {
            "iceberg": {"data": {"files": 5, "bytes": 500}, "iceberg_manifest": {"files": 2, "bytes": 9}}
        },
        "layout_after_stream_total": {"files": 7, "bytes": 509},
        "small_data_files": {"iceberg": {"data_files": 5, "small": 4, "limit_bytes": 1 << 20}},
        "cpu": {"foreign_cores": 0.2, "psi": {"memory_full": 0.0}},
        "interference": False,
        "verify": _verify(counts or {}),
        "env": {"hardware": {"cpu_model": "x", "cores": 1, "mem_mb": 2048, "kernel": "k"}},
    }


def test_cross_check_detects_disagreeing_variants():
    same = [fake_run(v, 1) for v in "ABC"]
    assert all(c["equal"] for c in report_stream.cross_check(same))
    differ = same[:2] + [fake_run("C", 1, counts={"orders": 2})]
    bad = [c for c in report_stream.cross_check(differ) if not c["equal"]]
    assert [c["table"] for c in bad] == ["orders"]


def test_render_writes_tables_and_charts(tmp_path: Path):
    runs = tmp_path / "runs"
    runs.mkdir()
    for v, fc in (("A", None), ("B", 1), ("C", None)):
        for ck in (10, 60, 300):
            for rep in (1, 2, 3):
                r = fake_run(v, rep, ck, fc=fc)
                (runs / f"stream-live-{v}-{ck}-{rep}.json").write_text(json.dumps(r))
    report_stream.render(runs, tmp_path)
    for name in (
        "stream_runs.csv",
        "stream_sweep_summary.csv",
        "stream_correctness.csv",
        "stream_sweep.png",
        "stream_visibility.png",
    ):
        assert (tmp_path / name).exists(), name
    (runs / "stream-live-C-10-9.json").write_text(json.dumps(fake_run("C", 9, counts={"lineitem": 7})))
    with pytest.raises(AssertionError):
        report_stream.render(runs, tmp_path)
