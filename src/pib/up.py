"""Bring the stack up and make it usable: wait for health, bootstrap Polaris, refresh Trino's token."""

from __future__ import annotations

import subprocess

from . import catalog, config, stack


def ensure(restart_trino: bool = True) -> None:
    stack.up()
    stack.wait_until(lambda: catalog.token(), 180, "Polaris")
    catalog.bootstrap()
    if restart_trino:
        # Trino keeps the OAuth token it got from the previous Polaris instance
        subprocess.run(["podman", "restart", f"{config.COMPOSE_PROJECT}-trino-1"], capture_output=True, check=False)
    import requests
    stack.wait_until(lambda: requests.get(f"http://{config.TRINO_HOST}:{config.TRINO_PORT}/v1/info", timeout=3).json().get("starting") is False,
                     240, "Trino")
