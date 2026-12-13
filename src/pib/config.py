"""Static configuration: endpoints, local credentials, schemas, variants and pinned versions.

Every credential here is a local-only default for the throwaway Compose stack (it matches
compose.yaml) and can be overridden through environment variables.
"""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.environ.get("PIB_DATA_DIR", ROOT / "data"))
BUILD_DIR = ROOT / "build"
SQL_BUILD_DIR = BUILD_DIR / "sql"
RESULTS_DIR = Path(os.environ.get("PIB_RESULTS_DIR", ROOT / "results"))
QUERY_DIR = ROOT / "queries"

# Local-only default credentials (see compose.yaml). Not secrets.
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "pib-local-access")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "pib-local-secret-0001")
POLARIS_CLIENT_ID = os.environ.get("POLARIS_CLIENT_ID", "root")
POLARIS_CLIENT_SECRET = os.environ.get("POLARIS_CLIENT_SECRET", "pib-local-polaris-secret")

# Host-side endpoints (published on 127.0.0.1 by compose.yaml).
S3_ENDPOINT = f"http://127.0.0.1:{os.environ.get('S3_PORT', '9000')}"
POLARIS_URL = f"http://127.0.0.1:{os.environ.get('POLARIS_PORT', '8181')}"
FLINK_REST = f"http://127.0.0.1:{os.environ.get('FLINK_UI_PORT', '8081')}"
KAFKA_BOOTSTRAP = f"127.0.0.1:{os.environ.get('KAFKA_PORT', '9094')}"

# In-network endpoints (used inside Flink SQL, which runs in the Compose network).
NET_S3 = "http://rustfs:9000"
NET_POLARIS = "http://polaris:8181/api/catalog"
NET_KAFKA = "kafka:9092"

# Container CLI used for exec/logs/stats: docker if present, else podman (the reference setup).
CONTAINER_CLI = os.environ.get("PIB_CONTAINER_CLI") or ("docker" if shutil.which("docker") else "podman")
COMPOSE_PROJECT = "pib"
FLINK_JM_CONTAINER = f"{COMPOSE_PROJECT}-flink-jobmanager-1"
POLARIS_CONTAINER = f"{COMPOSE_PROJECT}-polaris-1"

BUCKET = "warehouse"
LAKE_PREFIX = "lake"  # Paimon warehouse = s3://warehouse/lake ; Polaris base = s3://warehouse/lake/iceberg
POLARIS_CATALOG = "pib"
POLARIS_REALM = "POLARIS"

# Marker rows (freshness probes) live in orders at keys >= MARKER_BASE and are excluded from
# every correctness comparison.
MARKER_BASE = 9_000_000_000

# Pinned versions, recorded into every run's metadata. Keep in sync with compose.yaml
# and docker/flink/Dockerfile (tests/test_config.py checks that).
VERSIONS = {
    "flink": "2.2.2",
    "paimon": "2.1.1",
    "iceberg_flink_runtime": "1.12.0",
    "flink_kafka_connector": "5.1.0-2.2",
    "hadoop_client": "3.4.3",
    "polaris": "1.9.1",
    "kafka": "4.2.2",
    "rustfs": "1.0.7",
    "duckdb": "1.5.6",
}

# (name, flink/iceberg type, key?)  Types match what DuckDB's tpch extension generates.
D = "DECIMAL(15,2)"
SCHEMAS: dict[str, list[tuple[str, str]]] = {
    "part": [
        ("p_partkey", "BIGINT"),
        ("p_name", "STRING"),
        ("p_mfgr", "STRING"),
        ("p_brand", "STRING"),
        ("p_type", "STRING"),
        ("p_size", "INT"),
        ("p_container", "STRING"),
        ("p_retailprice", D),
        ("p_comment", "STRING"),
    ],
    "partsupp": [
        ("ps_partkey", "BIGINT"),
        ("ps_suppkey", "BIGINT"),
        ("ps_availqty", "INT"),
        ("ps_supplycost", D),
        ("ps_comment", "STRING"),
    ],
    "region": [("r_regionkey", "BIGINT"), ("r_name", "STRING"), ("r_comment", "STRING")],
    "nation": [
        ("n_nationkey", "BIGINT"),
        ("n_name", "STRING"),
        ("n_regionkey", "BIGINT"),
        ("n_comment", "STRING"),
    ],
    "supplier": [
        ("s_suppkey", "BIGINT"),
        ("s_name", "STRING"),
        ("s_address", "STRING"),
        ("s_nationkey", "BIGINT"),
        ("s_phone", "STRING"),
        ("s_acctbal", D),
        ("s_comment", "STRING"),
    ],
    "customer": [
        ("c_custkey", "BIGINT"),
        ("c_name", "STRING"),
        ("c_address", "STRING"),
        ("c_nationkey", "BIGINT"),
        ("c_phone", "STRING"),
        ("c_acctbal", D),
        ("c_mktsegment", "STRING"),
        ("c_comment", "STRING"),
    ],
    "orders": [
        ("o_orderkey", "BIGINT"),
        ("o_custkey", "BIGINT"),
        ("o_orderstatus", "STRING"),
        ("o_totalprice", D),
        ("o_orderdate", "DATE"),
        ("o_orderpriority", "STRING"),
        ("o_clerk", "STRING"),
        ("o_shippriority", "INT"),
        ("o_comment", "STRING"),
    ],
    "lineitem": [
        ("l_orderkey", "BIGINT"),
        ("l_partkey", "BIGINT"),
        ("l_suppkey", "BIGINT"),
        ("l_linenumber", "INT"),
        ("l_quantity", D),
        ("l_extendedprice", D),
        ("l_discount", D),
        ("l_tax", D),
        ("l_returnflag", "STRING"),
        ("l_linestatus", "STRING"),
        ("l_shipdate", "DATE"),
        ("l_commitdate", "DATE"),
        ("l_receiptdate", "DATE"),
        ("l_shipinstruct", "STRING"),
        ("l_shipmode", "STRING"),
        ("l_comment", "STRING"),
    ],
}
PRIMARY_KEYS = {
    "region": ["r_regionkey"],
    "nation": ["n_nationkey"],
    "supplier": ["s_suppkey"],
    "customer": ["c_custkey"],
    "part": ["p_partkey"],
    "partsupp": ["ps_partkey", "ps_suppkey"],
    "orders": ["o_orderkey"],
    "lineitem": ["l_orderkey", "l_linenumber"],
}
TABLES = list(SCHEMAS)
STREAMED_TABLES = ["orders", "lineitem"]

VARIANT_LABELS = {
    "A": "A: Paimon native",
    "B": "B: Paimon + Iceberg metadata",
    "C": "C: native Iceberg",
}


@dataclass(frozen=True)
class RunSpec:
    """One measured run: a variant plus its writer settings."""

    variant: str  # "A" | "B" | "C"
    checkpoint_s: int = 10
    # Paimon only: 'full-compaction.delta-commits'; None = option not set (Paimon default).
    fc_delta_commits: int | None = None
    sf: float = 0.1
    paimon_buckets: int = 2
    # False: tables without a primary key (diagnostic runs only; every measured run uses primary keys)
    pk: bool = True

    @property
    def run_id(self) -> str:
        fc = "" if self.variant == "C" else f"-fc{self.fc_delta_commits or 0}"
        return f"{self.variant.lower()}-c{self.checkpoint_s}{fc}{'' if self.pk else '-nopk'}"

    @property
    def namespace(self) -> str:
        # one namespace per run, so runs never share files; suffixed with the scale factor
        return f"r_{self.run_id.replace('-', '_')}_sf{str(self.sf).replace('.', '_')}"

    @property
    def is_paimon(self) -> bool:
        return self.variant in ("A", "B")


def table_prefixes(spec: RunSpec) -> dict[str, str]:
    """Object-store prefixes that hold a run's files, by role."""
    ns = spec.namespace
    if spec.is_paimon:
        out = {"paimon": f"{LAKE_PREFIX}/{ns}.db/"}
        if spec.variant == "B":
            out["iceberg_view"] = f"{LAKE_PREFIX}/iceberg/{ns}/"
        return out
    return {"iceberg": f"{LAKE_PREFIX}/iceberg/{ns}/"}
