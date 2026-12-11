"""Keeping each variant healthy: Paimon compaction and snapshot expiry (Flink), Iceberg rewrite/expire (Spark).

Times are the engine's own job durations. For Paimon the Flink REST job duration; for Iceberg the
'Time taken' that spark-sql prints per statement (the Spark JVM start-up is not included in either).
"""

from __future__ import annotations

import re
import time

from . import config, flink, sqlgen, stack
from .config import RunSpec


def _flink_proc(spec: RunSpec, proc: str, table: str, args: str) -> float:
    _, jobs = flink.run_sql(
        f"{proc}_{spec.run_id}_{table}", [*sqlgen.PREAMBLE, *sqlgen.paimon_proc(spec, proc, table, args)]
    )
    return sum(j["duration"] for j in jobs) / 1000.0


def spark_sql(statements: list[str], name: str) -> tuple[str, list[float]]:
    """Run statements with spark-sql in a throwaway container; returns (stdout, seconds per statement)."""
    conf = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.pib": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.pib.type": "rest",
        "spark.sql.catalog.pib.uri": config.NET_POLARIS,
        "spark.sql.catalog.pib.warehouse": config.POLARIS_CATALOG,
        "spark.sql.catalog.pib.credential": f"{config.POLARIS_CLIENT_ID}:{config.POLARIS_CLIENT_SECRET}",
        "spark.sql.catalog.pib.scope": "PRINCIPAL_ROLE:ALL",
        "spark.sql.catalog.pib.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "spark.sql.catalog.pib.s3.endpoint": config.NET_S3,
        "spark.sql.catalog.pib.s3.path-style-access": "true",
        "spark.sql.catalog.pib.s3.access-key-id": config.S3_ACCESS_KEY,
        "spark.sql.catalog.pib.s3.secret-access-key": config.S3_SECRET_KEY,
        "spark.sql.catalog.pib.client.region": "us-east-1",
        "spark.driver.memory": "1500m",
        "spark.sql.shuffle.partitions": "4",
        "spark.ui.enabled": "false",
    }
    path = flink.write_sql(f"spark_{name}", statements)
    args = ["run", "--rm", "-T", "spark", "/opt/spark/bin/spark-sql", "--master", "local[2]"]
    for k, v in conf.items():
        args += ["--conf", f"{k}={v}"]
    args += ["-f", f"/opt/pib/sql/{path.name}"]
    r = stack.compose(*args, capture=True, check=False, timeout=3600)
    out = r.stdout + r.stderr
    if r.returncode != 0:
        raise RuntimeError(f"spark-sql failed: {out[-2500:]}")
    return out, [float(x) for x in re.findall(r"Time taken: ([\d.]+) seconds", out)]


def run(spec: RunSpec) -> dict:
    out: dict = {}
    ns = spec.namespace
    if spec.is_paimon:
        for t in config.STREAMED_TABLES:
            out[f"full_compaction_{t}_s"] = _flink_proc(spec, "compact", t, "compact_strategy => 'full'")
        out["expire_snapshots_s"] = sum(
            _flink_proc(spec, "expire_snapshots", t, "retain_max => 1, retain_min => 1")
            for t in config.STREAMED_TABLES
        )
        older = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
        out["remove_orphan_files_s"] = sum(
            _flink_proc(spec, "remove_orphan_files", t, f"older_than => '{older}'")
            for t in config.STREAMED_TABLES
        )
        return out
    stmts = []
    for t in config.STREAMED_TABLES:
        stmts.append(
            f"CALL pib.system.rewrite_data_files(table => '{ns}.{t}', options => map('rewrite-all', 'true'));"
        )
    now = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    for t in config.STREAMED_TABLES:
        stmts.append(
            f"CALL pib.system.expire_snapshots(table => '{ns}.{t}', older_than => TIMESTAMP '{now}', retain_last => 1);"
        )
    for t in config.STREAMED_TABLES:
        stmts.append(
            f"CALL pib.system.remove_orphan_files(table => '{ns}.{t}', older_than => TIMESTAMP '{now}');"
        )
    log, times = spark_sql(stmts, spec.run_id)
    n = len(config.STREAMED_TABLES)
    if len(times) >= 3 * n:
        out["rewrite_data_files_s"] = {t: times[i] for i, t in enumerate(config.STREAMED_TABLES)}
        out["expire_snapshots_s"] = sum(times[n : 2 * n])
        out["remove_orphan_files_s"] = sum(times[2 * n : 3 * n])
    else:
        out["raw_times"] = times
        out["spark_output_tail"] = log[-1500:]
    return out
