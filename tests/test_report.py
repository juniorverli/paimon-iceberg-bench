from pathlib import Path

from pib import readers, report


def job(start=0, w_end=800, c_end=1000, end=1100):
    return {
        "start_ms": start,
        "end_ms": end,
        "duration_ms": end - start,
        "vertices": [
            {
                "role": "source",
                "start_ms": 10,
                "end_ms": 700,
                "duration_ms": 690,
                "read_records": 1000,
                "write_records": 1000,
            },
            {
                "role": "writer",
                "start_ms": 20,
                "end_ms": w_end,
                "duration_ms": 780,
                "read_records": 1000,
                "write_records": 2,
            },
            {
                "role": "committer",
                "start_ms": 30,
                "end_ms": c_end,
                "duration_ms": 970,
                "read_records": 2,
                "write_records": 0,
            },
        ],
    }


def test_phase_split_adds_up():
    p = report.phases(job())
    assert p == {"read_s": 0.7, "write_s": 0.1, "commit_tail_s": 0.2, "finalize_s": 0.1}


def run(variant, sf, rep, secs):
    return {
        "spec": {"variant": variant, "sf": sf},
        "rep": rep,
        "job_seconds_sum": secs,
        "makespan_s": secs + 1,
        "insert_wall_s": secs + 5,
        "tables": {"lineitem": job()},
        "layout_total": {"files": 10, "bytes": 1000},
        "interference": False,
        "commits": [{"type": "paimon_commit", "duration_ms": 50.0, "publish_ms": 100.0}],
        "polaris": [{"type": "polaris_commit", "duration_ms": 20}],
        "verify": {"all_ok": True},
        "cpu": {"foreign_cores": 0.1, "psi": {"memory_some": 0.01}},
        "flink_tm": [{"totalProcessMemory": 4096 * 2**20}],
    }


def test_summary_uses_median_and_spread():
    s = report.bulk_summary([run("A", 1.0, i, x) for i, x in enumerate([10, 12, 30])])
    assert (
        s[0]["job_seconds_sum_median"] == 12
        and s[0]["job_seconds_sum_min"] == 10
        and s[0]["job_seconds_sum_max"] == 30
    )
    assert (
        s[0]["rows_total"] == 1000 and s[0]["verified"] is True and s[0]["iceberg_publish_ms_median"] == 100.0
    )


def test_charts_render(tmp_path: Path):
    runs = [run(v, sf, 1, 10 + i) for sf in (1.0, 3.0) for i, v in enumerate("ABC")]
    for r in runs:
        r["env"] = {"hardware": {"cpu_model": "x", "cores": 1, "mem_mb": 2048, "kernel": "k"}}
    paths = report.chart_bulk(runs, tmp_path, "meta")
    assert all(p.exists() and p.stat().st_size > 1000 for p in paths)


def test_rows_equal_compare():
    a = readers.normalize([(1, "x ", 2.5)])
    assert readers.rows_equal(a, readers.normalize([(1, "x ", "2.50")]))[0]
    assert not readers.rows_equal(a, readers.normalize([(1, "x ", 2.6)]))[0]
    assert not readers.rows_equal(a, [])[0]


def test_paired_ratios_and_ranking_note():
    runs = [run("A", 1.0, i, x) for i, x in enumerate([10, 12, 14])] + [
        run("C", 1.0, i, x) for i, x in enumerate([20, 18, 30])
    ]
    ratios = report.paired_ratios(runs)
    assert [round(r["ratio"], 2) for r in ratios] == [2.0, 1.5, 2.14]
    notes = report.ranking_note(report.bulk_summary(runs))
    assert notes == ["SF1: A and C do not overlap (10.0-14.0 s vs 18.0-30.0 s): A faster in every run"]
    runs.append(run("C", 1.0, 3, 11))
    assert "no ranking" in report.ranking_note(report.bulk_summary(runs))[0]
