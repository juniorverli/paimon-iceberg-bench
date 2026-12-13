from pib import flink, logparse

TM = """2026-12-11 17:04:28,758 INFO  org.apache.paimon.operation.FileStoreCommitImpl              [] - Ready to commit to table orders, number of commit messages: 2
2026-12-11 17:04:28,851 INFO  org.apache.paimon.operation.FileStoreCommitImpl              [] - Successfully commit snapshot 1 to table orders by user 1de39e00-b817 with identifier 9223372036854775807 and kind APPEND.
2026-12-11 16:58:41,974 INFO  org.apache.iceberg.flink.sink.IcebergFilesCommitter          [] - Committing append for checkpoint 9223372036854775807 to table tgt.ns.region branch main with summary: CommitSummary{dataFilesCount=2, dataFilesRecordCount=5, dataFilesByteCount=2675, deleteFilesCount=1, deleteFilesRecordCount=3, deleteFilesByteCount=100}
2026-12-11 16:58:42,134 INFO  org.apache.iceberg.flink.sink.IcebergFilesCommitter          [] - Committed append to table: tgt.ns.region, branch: main, checkpointId 9223372036854775807 in 159 ms
"""


def test_commit_log_parsing(monkeypatch):
    monkeypatch.setattr(logparse, "container_logs", lambda c, s: TM.splitlines())
    ev = logparse.flink_commit_events(0)
    p = next(e for e in ev if e["type"] == "paimon_commit")
    assert (
        p["table"] == "orders"
        and p["snapshot"] == 1
        and p["kind"] == "APPEND"
        and round(p["duration_ms"]) == 93
    )
    i = next(e for e in ev if e["type"] == "iceberg_commit")
    assert (
        i["table"] == "region"
        and i["duration_ms"] == 159
        and i["data_files"] == 2
        and i["delete_files"] == 1
        and i["delete_bytes"] == 100
    )


def test_polaris_access_log_parsing(monkeypatch):
    line = (
        "2026-12-11 17:01:01,015 INFO  [io.qua.htt.access-log] [x,POLARIS] [,,,] (executor-thread-3) 10.89.0.9 - root "
        '[[11/Dec/2026:17:01:01 +0000]] "POST /api/catalog/v1/pib/namespaces/ns1/tables/orders HTTP/1.1" 200 2302 37'
    )
    monkeypatch.setattr(logparse, "container_logs", lambda c, s: [line, line.replace("37", "-")])
    ev = logparse.polaris_commit_events("ns1", 0)
    assert len(ev) == 1 and ev[0]["table"] == "orders" and ev[0]["duration_ms"] == 37


def test_publish_pairing():
    paimon = [
        {"type": "paimon_commit", "t": 10.0, "table": "orders"},
        {"type": "paimon_commit", "t": 20.0, "table": "orders"},
    ]
    pol = [
        {"t": 10.12, "table": "orders", "duration_ms": 30},
        {"t": 20.2, "table": "orders", "duration_ms": 40},
    ]
    out = logparse.pair_paimon_publish(paimon, pol)
    assert [round(o["publish_ms"]) for o in out] == [120, 200]


def test_tableau_parsing():
    out = "\n".join(
        [
            "+----+---+",
            "| a  | b |",
            "+----+---+",
            "|  1 | x |",
            "|  2 |   y |",
            "+----+---+",
            "2 rows in set",
            "+---+",
            "| c |",
            "+---+",
            "| 9 |",
            "+---+",
        ]
    )
    assert flink.parse_tableau(out) == [[["1", "x"], ["2", "y"]], [["9"]]]
