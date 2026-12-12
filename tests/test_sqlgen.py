from pib import config, sqlgen
from pib.config import RunSpec


def test_variant_b_publishes_iceberg_metadata_to_polaris_and_a_does_not():
    a = "\n".join(sqlgen.create_tables(RunSpec("A", fc_delta_commits=5)))
    b = "\n".join(sqlgen.create_tables(RunSpec("B", fc_delta_commits=5)))
    assert "metadata.iceberg.storage" not in a
    assert "'metadata.iceberg.storage'='rest-catalog'" in b and "metadata.iceberg.rest.uri" in b
    assert "'full-compaction.delta-commits'='5'" in a and "'full-compaction.delta-commits'='5'" in b


def test_variant_c_is_iceberg_v2_and_stream_uses_upsert_hint():
    c = RunSpec("C")
    ddl = "\n".join(sqlgen.create_tables(c))
    assert "'format-version'='2'" in ddl and "'type'='iceberg'" in ddl
    stream = "\n".join(sqlgen.stream_sql(c, "tag", {"orders": 10, "lineitem": 20}))
    assert "upsert-enabled" in stream and "offset:20" in stream
    assert "upsert-enabled" not in "\n".join(
        sqlgen.stream_sql(RunSpec("A"), "tag", {"orders": 1, "lineitem": 1})
    )


def test_checkpoint_interval_and_no_upsert_materialize():
    s = "\n".join(sqlgen.stream_sql(RunSpec("B", checkpoint_s=60), "t", {"orders": 1, "lineitem": 1}))
    assert "'execution.checkpointing.interval' = '60s'" in s
    assert "'table.exec.sink.upsert-materialize' = 'NONE'" in s


def test_bulk_insert_covers_all_tables_and_ddl_has_primary_keys():
    sql = sqlgen.insert_sql(RunSpec("C", sf=1), "/data/sf1_0")
    assert sum(s.startswith("INSERT INTO") for s in sql) == len(config.TABLES)
    assert all("PRIMARY KEY" in s for s in sqlgen.create_tables(RunSpec("C")) if s.startswith("CREATE TABLE"))
