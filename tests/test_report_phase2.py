from pib.report_phase2 import commit_visibility, paired, q


def _hist(*triggers):
    return {
        "history": [{"id": i + 1, "status": "COMPLETED", "trigger_ms": t} for i, t in enumerate(triggers)]
    }


def test_percentile_interpolates():
    assert q([1, 2, 3, 4], 0.5) == 2.5
    assert q([5], 0.99) == 5
    assert q([], 0.5) is None


def test_commit_visibility_paimon_uses_first_checkpoint_after_marker():
    r = {
        "checkpoints": _hist(10_000, 20_000, 30_000),
        "markers": [[1, 9_000], [2, 12_000], [3, 31_000]],
        "snapshots": {
            "orders": {
                "paimon": [
                    {"commitIdentifier": 1, "timeMillis": 10_500},
                    {"commitIdentifier": 1, "timeMillis": 10_900},  # COMPACT of the same commit: ignored
                    {"commitIdentifier": 3, "timeMillis": 30_400},  # checkpoint 2 wrote nothing for orders
                ]
            }
        },
    }
    # marker 1 -> checkpoint 1 (10.5 s); marker 2 -> checkpoint 2 has no snapshot, next is 3 (30.4 s);
    # marker 3 arrives after the last checkpoint: no estimate
    assert commit_visibility(r) == [1_500, 18_400]


def test_commit_visibility_iceberg_uses_checkpoint_of_snapshot():
    r = {
        "checkpoints": _hist(10_000, 20_000),
        "markers": [[1, 15_000]],
        "snapshots": {
            "orders": {"iceberg": [{"checkpoint": 1, "t_ms": 10_200}, {"checkpoint": 2, "t_ms": 20_300}]}
        },
    }
    assert commit_visibility(r) == [5_300]


def test_paired_ratios_match_repetitions():
    live = [
        {"variant": "B", "rep": 1, "probe_p95_s": 10.0},
        {"variant": "C", "rep": 1, "probe_p95_s": 12.0},
        {"variant": "B", "rep": 2, "probe_p95_s": 10.0},
        {"variant": "C", "rep": 2, "probe_p95_s": 8.0},
        {"variant": "C", "rep": 3, "probe_p95_s": 9.0},  # no B rep 3: not paired
    ]
    rows = {r["metric"] + r["ratio"]: r for r in paired({"live": live, "catchup": []})}
    got = rows["probe_p95_sC/B"]
    assert got["pairs"] == 2 and got["min"] == 0.8 and got["max"] == 1.2
