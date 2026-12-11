"""Apache Polaris bootstrap and thin REST helpers (token, catalog, namespaces)."""

from __future__ import annotations

import requests

from . import config


def token() -> str:
    r = requests.post(
        f"{config.POLARIS_URL}/api/catalog/v1/oauth/tokens",
        auth=(config.POLARIS_CLIENT_ID, config.POLARIS_CLIENT_SECRET),
        headers={"Polaris-Realm": config.POLARIS_REALM},
        data={"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"},
        timeout=10,
    )
    r.raise_for_status()
    return r.json()["access_token"]


def _headers(tok: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {tok}", "Polaris-Realm": config.POLARIS_REALM}


def catalog_payload() -> dict:
    base = f"s3://{config.BUCKET}/{config.LAKE_PREFIX}/iceberg"
    return {
        "catalog": {
            "name": config.POLARIS_CATALOG,
            "type": "INTERNAL",
            "readOnly": False,
            # The base location must be <paimon-warehouse>/iceberg: Polaris only accepts
            # metadata files that live under the table's location, and that is where Paimon
            # writes its Iceberg metadata. See README, "Catalog layout".
            "properties": {"default-base-location": base},
            "storageConfigInfo": {
                "storageType": "S3",
                "allowedLocations": [f"s3://{config.BUCKET}/{config.LAKE_PREFIX}/"],
                # Polaris itself talks to RustFS on the Compose network. No `endpoint` is set
                # on purpose: Polaris would hand it to clients, and host-side and in-network
                # clients need different endpoints.
                "endpointInternal": config.NET_S3,
                "pathStyleAccess": True,
                "region": "us-east-1",
                "stsUnavailable": True,
            },
        }
    }


def bootstrap() -> None:
    """Create the benchmark catalog and grant the root principal content management."""
    tok = token()
    h = _headers(tok)
    r = requests.post(
        f"{config.POLARIS_URL}/api/management/v1/catalogs", json=catalog_payload(), headers=h, timeout=20
    )
    if r.status_code not in (201, 409):
        raise RuntimeError(f"creating Polaris catalog failed: HTTP {r.status_code} {r.text}")
    g = requests.put(
        f"{config.POLARIS_URL}/api/management/v1/catalogs/{config.POLARIS_CATALOG}/catalog-roles/catalog_admin/grants",
        json={"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"},
        headers=h,
        timeout=20,
    )
    if g.status_code not in (200, 201):
        raise RuntimeError(f"granting CATALOG_MANAGE_CONTENT failed: HTTP {g.status_code} {g.text}")


def _api(path: str) -> str:
    return f"{config.POLARIS_URL}/api/catalog/v1/{config.POLARIS_CATALOG}{path}"


def list_tables(namespace: str) -> list[str]:
    r = requests.get(_api(f"/namespaces/{namespace}/tables"), headers=_headers(token()), timeout=20)
    if r.status_code == 404:
        return []
    r.raise_for_status()
    return [i["name"] for i in r.json().get("identifiers", [])]


def namespace_exists(namespace: str) -> bool:
    return (
        requests.get(_api(f"/namespaces/{namespace}"), headers=_headers(token()), timeout=20).status_code
        == 200
    )


def load_table(namespace: str, table: str) -> dict | None:
    r = requests.get(_api(f"/namespaces/{namespace}/tables/{table}"), headers=_headers(token()), timeout=30)
    if r.status_code == 404:
        return None
    r.raise_for_status()
    return r.json()


def drop_namespace(namespace: str) -> None:
    """Drop all tables (without purge: files are removed from the object store separately) and the namespace."""
    h = _headers(token())
    for t in list_tables(namespace):
        requests.delete(_api(f"/namespaces/{namespace}/tables/{t}"), headers=h, timeout=30)
    requests.delete(_api(f"/namespaces/{namespace}"), headers=h, timeout=20)
