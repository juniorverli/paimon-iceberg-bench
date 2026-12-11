"""Bring the stack up and make it usable: wait for health and bootstrap the Polaris catalog."""

from __future__ import annotations

from . import catalog, stack


def ensure() -> None:
    stack.up()
    stack.wait_until(lambda: catalog.token(), 180, "Polaris")
    catalog.bootstrap()
