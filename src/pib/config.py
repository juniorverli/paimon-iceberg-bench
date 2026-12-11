"""Static configuration: endpoints, local credentials, variants and pinned versions.

Every credential here is a local-only default for the throwaway Compose stack (it matches
compose.yaml) and can be overridden through environment variables.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = Path(os.environ.get("PIB_DATA_DIR", ROOT / "data"))
BUILD_DIR = ROOT / "build"
SQL_BUILD_DIR = BUILD_DIR / "sql"
RESULTS_DIR = Path(os.environ.get("PIB_RESULTS_DIR", ROOT / "results"))
RUNS_DIR = ROOT / "runs"
QUERY_DIR = ROOT / "queries"

# Local-only default credentials (see compose.yaml). Not secrets.
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "pib-local-access")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "pib-local-secret-0001")
POLARIS_CLIENT_ID = os.environ.get("POLARIS_CLIENT_ID", "root")
POLARIS_CLIENT_SECRET = os.environ.get("POLARIS_CLIENT_SECRET", "pib-local-polaris-secret")

# Host-side endpoints (published on 127.0.0.1 by compose.yaml).
S3_ENDPOINT = f"http://127.0.0.1:{os.environ.get('S3_PORT', '9000')}"
POLARIS_URL = f"http://127.0.0.1:{os.environ.get('POLARIS_PORT', '8181')}"
TRINO_HOST, TRINO_PORT = "127.0.0.1", int(os.environ.get("TRINO_PORT", "8080"))
FLINK_REST = f"http://127.0.0.1:{os.environ.get('FLINK_UI_PORT', '8081')}"
KAFKA_BOOTSTRAP = f"127.0.0.1:{os.environ.get('KAFKA_PORT', '9094')}"

# In-network endpoints (used inside Flink SQL, which runs in the Compose network).
NET_S3 = "http://rustfs:9000"
NET_POLARIS = "http://polaris:8181/api/catalog"
NET_KAFKA = "kafka:9092"

BUCKET = "warehouse"
LAKE_PREFIX = "lake"  # Paimon warehouse = s3://warehouse/lake ; Polaris base = s3://warehouse/lake/iceberg
POLARIS_CATALOG = "pib"
POLARIS_REALM = "POLARIS"

TPCH_TABLES = ["region", "nation", "supplier", "customer", "orders", "lineitem"]
DIM_TABLES = ["region", "nation", "supplier", "customer"]
FACT_TABLES = ["orders", "lineitem"]
PRIMARY_KEYS = {"orders": ["o_orderkey"], "lineitem": ["l_orderkey", "l_linenumber"]}

# Pinned versions, recorded into every run's metadata.json. Keep in sync with compose.yaml
# and docker/flink/Dockerfile (tests/test_config.py checks that).
VERSIONS = {
    "flink": "2.2.2",
    "paimon": "2.1.1",
    "iceberg_flink_runtime": "1.12.0",
    "flink_kafka_connector": "5.1.0-2.2",
    "hadoop_client": "3.4.3",
    "polaris": "1.9.1",
    "trino": "484",
    "kafka": "4.2.2",
    "rustfs": "1.0.7",
}


@dataclass(frozen=True)
class Variant:
    """One way of writing the tables.

    kind="iceberg": native Iceberg table written by the Flink Iceberg sink (upsert mode).
    kind="paimon":  Paimon PK table with Iceberg metadata published to Polaris (rest-catalog).
    """

    id: str
    kind: str
    checkpoint_s: int = 10
    # Paimon only: 'full-compaction.delta-commits'; None = option not set.
    full_compaction_delta_commits: int | None = None
    iceberg_format_version: int = 2
    paimon_deletion_vectors: bool = False
    extra: dict[str, str] = field(default_factory=dict)

    @property
    def namespace(self) -> str:
        return "v_" + self.id.replace("-", "_")

    def with_checkpoint(self, seconds: int) -> Variant:
        suffix = f"-c{seconds}"
        return Variant(
            id=self.id.split("-c")[0] + suffix, kind=self.kind, checkpoint_s=seconds,
            full_compaction_delta_commits=self.full_compaction_delta_commits,
            iceberg_format_version=self.iceberg_format_version,
            paimon_deletion_vectors=self.paimon_deletion_vectors, extra=dict(self.extra),
        )


def default_variants() -> dict[str, Variant]:
    vs = [
        Variant("iceberg-v2", "iceberg"),
        Variant("paimon-fc1", "paimon", full_compaction_delta_commits=1),
        Variant("paimon-fc5", "paimon", full_compaction_delta_commits=5),
        Variant("paimon-fc20", "paimon", full_compaction_delta_commits=20),
        Variant("paimon-nofc", "paimon", full_compaction_delta_commits=None),
    ]
    return {v.id: v for v in vs}


def s3_table_prefixes(variant: Variant, table: str) -> dict[str, str]:
    """Object-store prefixes that hold a table's files, by role."""
    ns = variant.namespace
    if variant.kind == "paimon":
        return {
            "paimon": f"{LAKE_PREFIX}/{ns}.db/{table}/",
            "iceberg_view": f"{LAKE_PREFIX}/iceberg/{ns}/{table}/",
        }
    return {"iceberg": f"{LAKE_PREFIX}/iceberg/{ns}/{table}/"}
