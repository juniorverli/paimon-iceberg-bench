import re

from pib import config


def test_pinned_versions_match_compose_and_dockerfile():
    compose = (config.ROOT / "compose.yaml").read_text()
    docker = (config.ROOT / "docker/flink/Dockerfile").read_text()
    v = config.VERSIONS
    assert f"rustfs/rustfs:{v['rustfs']}" in compose
    assert f"apache/polaris:{v['polaris']}" in compose
    assert f"apache/kafka:{v['kafka']}" in compose
    assert f"apache/flink:{v['flink']}-java17" in docker
    assert f"ARG PAIMON_VERSION={v['paimon']}" in docker
    assert f"ARG ICEBERG_VERSION={v['iceberg_flink_runtime']}" in docker
    assert f"ARG KAFKA_CONNECTOR_VERSION={v['flink_kafka_connector']}" in docker
    assert f"ARG HADOOP_VERSION={v['hadoop_client']}" in docker


def test_no_floating_image_tags():
    compose = (config.ROOT / "compose.yaml").read_text()
    for img in re.findall(r"image:\s*(\S+)", compose):
        if img.startswith("pib-"):
            continue
        assert ":" in img and not img.endswith(":latest"), img


def test_every_table_has_keys_in_schema():
    assert set(config.TABLES) == {
        "part",
        "partsupp",
        "region",
        "nation",
        "supplier",
        "customer",
        "orders",
        "lineitem",
    }
    for t, pk in config.PRIMARY_KEYS.items():
        cols = {c for c, _ in config.SCHEMAS[t]}
        assert set(pk) <= cols


def test_run_spec_ids_and_prefixes():
    c = config.RunSpec("C", checkpoint_s=60, sf=1.0)
    b = config.RunSpec("B", checkpoint_s=10, fc_delta_commits=5, sf=0.1)
    assert c.run_id == "c-c60" and b.run_id == "b-c10-fc5"
    assert "." not in b.namespace and "-" not in b.namespace
    assert set(config.table_prefixes(b)) == {"paimon", "iceberg_view"}
    assert set(config.table_prefixes(config.RunSpec("A"))) == {"paimon"}
    assert set(config.table_prefixes(c)) == {"iceberg"}


def test_local_credentials_are_marked_local_only():
    assert "LOCAL USE ONLY" in (config.ROOT / "compose.yaml").read_text()
