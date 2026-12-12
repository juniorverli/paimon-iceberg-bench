"""Bring the stack up and make it usable: wait for health and bootstrap the Polaris catalog."""

from __future__ import annotations

from . import catalog, stack


def ensure(services: list[str] | None = None) -> None:
    stack.up(services)
    stack.wait_until(lambda: catalog.token(), 180, "Polaris")
    catalog.bootstrap()
