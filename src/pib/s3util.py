"""Object-store (RustFS) inspection: file counts and bytes by role, and cleanup."""

from __future__ import annotations

import re
from collections import defaultdict

import boto3
from botocore.config import Config

from . import config


def client():
    return boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.S3_ACCESS_KEY,
        aws_secret_access_key=config.S3_SECRET_KEY,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 3}),
    )


def list_objects(prefix: str) -> list[tuple[str, int]]:
    out, token = [], None
    s3 = client()
    while True:
        kw = {"Bucket": config.BUCKET, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        r = s3.list_objects_v2(**kw)
        out += [(o["Key"], o["Size"]) for o in r.get("Contents", [])]
        if not r.get("IsTruncated"):
            return out
        token = r["NextContinuationToken"]


def classify(key: str) -> str:
    """Role of an object, judged from its path and name."""
    name = key.rsplit("/", 1)[-1]
    if "/metadata/" in key:
        if (
            name.endswith(".metadata.json")
            or re.fullmatch(r"v\d+\.metadata\.json", name)
            or name == "version-hint.text"
        ):
            return "iceberg_metadata_json"
        if name.startswith("snap-") and name.endswith(".avro"):
            return "iceberg_manifest_list"
        if name.endswith(".avro"):
            return "iceberg_manifest"
        return "iceberg_other"
    if "/snapshot/" in key:
        return "paimon_snapshot"
    if "/manifest/" in key:
        return "paimon_manifest_list" if "manifest-list" in name else "paimon_manifest"
    if "/schema/" in key:
        return "paimon_schema"
    if "/index/" in key:
        return "paimon_index"
    if "/changelog/" in key or "/tag/" in key:
        return "paimon_other"
    if name.endswith(".parquet") or name.endswith(".orc"):
        return "data"
    return "other"


def layout(prefix: str, table: str | None = None) -> dict[str, dict[str, int]]:
    """{role: {files, bytes}} under prefix (optionally one table directory)."""
    agg: dict[str, dict[str, int]] = defaultdict(lambda: {"files": 0, "bytes": 0})
    for key, size in list_objects(prefix):
        if table and f"/{table}/" not in key:
            continue
        a = agg[classify(key)]
        a["files"] += 1
        a["bytes"] += size
    return dict(agg)


def delete_prefix(prefix: str) -> int:
    s3, n = client(), 0
    keys = [k for k, _ in list_objects(prefix)]
    for i in range(0, len(keys), 1000):
        s3.delete_objects(Bucket=config.BUCKET, Delete={"Objects": [{"Key": k} for k in keys[i : i + 1000]]})
        n += len(keys[i : i + 1000])
    return n


def paimon_snapshots(table_prefix: str) -> list[dict]:
    """Parsed Paimon snapshot files of a table (id, commitKind, timeMillis, watermark)."""
    import json

    s3, out = client(), []
    for key, _ in list_objects(table_prefix + "snapshot/"):
        name = key.rsplit("/", 1)[-1]
        if name.startswith("snapshot-"):
            body = json.loads(s3.get_object(Bucket=config.BUCKET, Key=key)["Body"].read())
            out.append(
                {
                    k: body.get(k)
                    for k in (
                        "id",
                        "commitKind",
                        "timeMillis",
                        "watermark",
                        "commitIdentifier",
                        "totalRecordCount",
                        "deltaRecordCount",
                    )
                }
            )
    return sorted(out, key=lambda s: s["id"])


def paimon_snapshots_since(table_prefix: str, after_id: int) -> list[dict]:
    """Paimon snapshots with id > after_id (cheap: reads only new snapshot files)."""
    import json

    s3, out = client(), []
    for key, _ in list_objects(table_prefix + "snapshot/snapshot-"):
        sid = int(key.rsplit("-", 1)[-1])
        if sid > after_id:
            body = json.loads(s3.get_object(Bucket=config.BUCKET, Key=key)["Body"].read())
            out.append({k: body.get(k) for k in ("id", "commitKind", "timeMillis", "watermark")})
    return sorted(out, key=lambda s: s["id"])


SMALL_FILE_BYTES = 1 << 20


def small_data_files(prefix: str, limit: int = SMALL_FILE_BYTES) -> dict[str, int]:
    """Data files (Parquet, including Iceberg delete files) under prefix: total and how many are below `limit`."""
    sizes = [size for key, size in list_objects(prefix) if classify(key) == "data"]
    return {"data_files": len(sizes), "small": sum(s < limit for s in sizes), "limit_bytes": limit}
