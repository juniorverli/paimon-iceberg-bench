"""Flink SQL generation for the three variants.

A  Paimon native            Paimon catalog, no Iceberg metadata.
B  Paimon + Iceberg view    same table definition plus metadata.iceberg.storage=rest-catalog (Polaris).
C  native Iceberg           Flink Iceberg sink -> Polaris, v2 upsert (equality deletes).
"""

from __future__ import annotations

import os

from . import config
from .config import RunSpec

# Parquet row group size, set explicitly and identically for Paimon and Iceberg. 128 MB is the default of both.
# (An earlier attempt to cure Iceberg's out-of-memory failure with 32 MB row groups was based on a wrong
# diagnosis; see README, "The SF3 Iceberg out-of-memory failure".) PIB_ROW_GROUP_MB overrides it for trials.
ROW_GROUP_BYTES = int(os.environ.get("PIB_ROW_GROUP_MB", "128")) * 1024 * 1024

PREAMBLE = [
    "SET 'sql-client.execution.result-mode' = 'tableau';",
    "SET 'table.display.max-column-width' = '200';",
    "SET 'sql-client.verbose' = 'true';",
]


def cols_ddl(table: str) -> str:
    return ",\n  ".join(f"`{c}` {t}" for c, t in config.SCHEMAS[table])


def pk(table: str) -> str:
    return ", ".join(f"`{c}`" for c in config.PRIMARY_KEYS[table])


def col_list(table: str) -> str:
    return ", ".join(f"`{c}`" for c, _ in config.SCHEMAS[table])


def paimon_catalog(name: str = "pm") -> str:
    return (
        f"CREATE CATALOG {name} WITH ('type'='paimon','warehouse'='s3://{config.BUCKET}/{config.LAKE_PREFIX}',"
        f"'s3.endpoint'='{config.NET_S3}','s3.path.style.access'='true',"
        f"'s3.access-key'='{config.S3_ACCESS_KEY}','s3.secret-key'='{config.S3_SECRET_KEY}');"
    )


def iceberg_catalog(name: str = "ice") -> str:
    return (
        f"CREATE CATALOG {name} WITH ('type'='iceberg','catalog-type'='rest','uri'='{config.NET_POLARIS}',"
        f"'warehouse'='{config.POLARIS_CATALOG}','credential'='{config.POLARIS_CLIENT_ID}:{config.POLARIS_CLIENT_SECRET}',"
        f"'scope'='PRINCIPAL_ROLE:ALL','io-impl'='org.apache.iceberg.aws.s3.S3FileIO',"
        f"'s3.endpoint'='{config.NET_S3}','s3.path-style-access'='true',"
        f"'s3.access-key-id'='{config.S3_ACCESS_KEY}','s3.secret-access-key'='{config.S3_SECRET_KEY}',"
        f"'client.region'='us-east-1');"
    )


def paimon_table_options(spec: RunSpec, table: str) -> str:
    opts = {
        "bucket": str(1 if table in ("region", "nation", "supplier", "customer") else spec.paimon_buckets),
        "file.format": "parquet",
        # same codec and level as the Iceberg tables, set explicitly rather than relying on defaults
        "file.compression": "zstd",
        "file.compression.zstd-level": "1",
        "parquet.block.size": str(ROW_GROUP_BYTES),
    }
    if spec.fc_delta_commits is not None:
        opts["full-compaction.delta-commits"] = str(spec.fc_delta_commits)
    if spec.variant == "B":
        opts.update(
            {
                "metadata.iceberg.storage": "rest-catalog",
                "metadata.iceberg.rest.uri": config.NET_POLARIS,
                "metadata.iceberg.rest.warehouse": config.POLARIS_CATALOG,
                "metadata.iceberg.rest.credential": f"{config.POLARIS_CLIENT_ID}:{config.POLARIS_CLIENT_SECRET}",
                "metadata.iceberg.rest.scope": "PRINCIPAL_ROLE:ALL",
            }
        )
    return ",".join(f"'{k}'='{v}'" for k, v in opts.items())


def target_catalog(spec: RunSpec) -> tuple[str, str]:
    """(create-catalog sql, catalog name) of the catalog the writer targets."""
    return (paimon_catalog("tgt"), "tgt") if spec.is_paimon else (iceberg_catalog("tgt"), "tgt")


def create_tables(spec: RunSpec) -> list[str]:
    cat, name = target_catalog(spec)
    ns = spec.namespace
    out = [cat, f"CREATE DATABASE IF NOT EXISTS {name}.`{ns}`;"]
    for t in config.TABLES:
        opts = (
            paimon_table_options(spec, t)
            if spec.is_paimon
            else "'format-version'='2','write.format.default'='parquet','write.parquet.compression-codec'='zstd','write.parquet.compression-level'='1',"
            f"'write.parquet.row-group-size-bytes'='{ROW_GROUP_BYTES}'"
        )
        key = f",\n  PRIMARY KEY ({pk(t)}) NOT ENFORCED" if spec.pk else ""
        if not spec.pk and spec.is_paimon:
            opts = ",".join(o for o in opts.split(",") if not o.startswith("'bucket'=")) + ",'bucket'='-1'"
        out.append(f"CREATE TABLE {name}.`{ns}`.`{t}` (\n  {cols_ddl(t)}{key}\n) WITH ({opts});")
    return out


def csv_sources(sf_dir_in_container: str) -> list[str]:
    out = []
    for t in config.TABLES:
        out.append(
            f"CREATE TEMPORARY TABLE src_{t} (\n  {cols_ddl(t)}\n) WITH ('connector'='filesystem',"
            f"'path'='{sf_dir_in_container}/csv/{t}.csv','format'='csv','csv.field-delimiter'='|');"
        )
    return out


def ddl_sql(spec: RunSpec) -> list[str]:
    return ["SET 'execution.runtime-mode' = 'batch';", *create_tables(spec)]


def insert_sql(spec: RunSpec, sf_dir_in_container: str, tables: list[str] | None = None) -> list[str]:
    """Bulk load: one INSERT ... SELECT per table, executed synchronously one after another."""
    ns = spec.namespace
    tables = tables or config.TABLES
    cat, _ = target_catalog(spec)
    # Diagnostic only (PIB_BULK_STREAMING_CHECKPOINT_S): run the same load as a bounded streaming job with periodic
    # checkpoints, to show that Iceberg's per-checkpoint writer state, not the data volume, sets its heap need.
    ck = os.environ.get("PIB_BULK_STREAMING_CHECKPOINT_S")
    mode = (
        ["SET 'execution.runtime-mode' = 'streaming';", f"SET 'execution.checkpointing.interval' = '{ck}s';"]
        if ck
        else ["SET 'execution.runtime-mode' = 'batch';"]
    )
    out = [
        *mode,
        "SET 'table.dml-sync' = 'true';",
        "SET 'parallelism.default' = '2';",
        cat,
        *csv_sources(sf_dir_in_container),
    ]
    for t in tables:
        out.append(f"INSERT INTO tgt.`{ns}`.`{t}` SELECT {col_list(t)} FROM src_{t};")
    return out


def kafka_sources(spec: RunSpec, run_tag: str, end_offsets: dict[str, int]) -> list[str]:
    """Kafka debezium-json sources, bounded at the exact end offsets of the replay."""
    out = []
    for t in config.STREAMED_TABLES:
        out.append(
            f"CREATE TEMPORARY TABLE k_{t} (\n  {cols_ddl(t)},\n  `kts` TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',\n"
            f"  WATERMARK FOR `kts` AS `kts`\n) WITH ('connector'='kafka',"
            f"'scan.bounded.mode'='specific-offsets','scan.bounded.specific-offsets'='partition:0,offset:{end_offsets[t]}',"
            f"'topic'='pib.{run_tag}.{t}','properties.bootstrap.servers'='{config.NET_KAFKA}',"
            f"'properties.group.id'='pib-{run_tag}-{t}','scan.startup.mode'='earliest-offset',"
            f"'format'='debezium-json','debezium-json.schema-include'='false');"
        )
    return out


def stream_sql(spec: RunSpec, run_tag: str, end_offsets: dict[str, int]) -> list[str]:
    ns = spec.namespace
    out = [
        "SET 'execution.runtime-mode' = 'streaming';",
        f"SET 'execution.checkpointing.interval' = '{spec.checkpoint_s}s';",
        "SET 'execution.checkpointing.min-pause' = '0s';",
        "SET 'parallelism.default' = '2';",
        "SET 'table.exec.sink.upsert-materialize' = 'NONE';",
        f"SET 'pipeline.name' = 'pib-stream-{spec.run_id}';",
        paimon_catalog("tgt") if spec.is_paimon else iceberg_catalog("tgt"),
        *kafka_sources(spec, run_tag, end_offsets),
        "EXECUTE STATEMENT SET",
        "BEGIN",
    ]
    for t in config.STREAMED_TABLES:
        hint = "" if spec.is_paimon else " /*+ OPTIONS('upsert-enabled'='true') */"
        out.append(f"INSERT INTO tgt.`{ns}`.`{t}`{hint} SELECT {col_list(t)} FROM k_{t};")
    out.append("END;")
    return out


def paimon_proc(spec: RunSpec, proc: str, table: str, args: str = "") -> list[str]:
    ns = spec.namespace
    return [
        "SET 'execution.runtime-mode' = 'batch';",
        "SET 'table.dml-sync' = 'true';",
        paimon_catalog("tgt"),
        f"CALL tgt.sys.{proc}(`table` => '{ns}.{table}'{', ' + args if args else ''});",
    ]


def read_catalog_sql(spec: RunSpec, via: str) -> list[str]:
    """Catalog statements for reading a run's tables with Flink. via: 'paimon' | 'iceberg'."""
    cat = paimon_catalog("rd") if via == "paimon" else iceberg_catalog("rd")
    return [
        "SET 'execution.runtime-mode' = 'batch';",
        "SET 'table.dml-sync' = 'true';",
        cat,
        "USE CATALOG rd;",
        f"USE `{spec.namespace}`;",
    ]
