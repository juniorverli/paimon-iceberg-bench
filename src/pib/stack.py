"""Docker Compose control: find a compose binary, start services, wait for health."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from pathlib import Path

from . import config


def _podman_socket() -> str | None:
    runtime = os.environ.get("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    sock = Path(runtime) / "podman" / "podman.sock"
    return f"unix://{sock}" if sock.exists() else None


def compose_cmd() -> list[str]:
    """`docker compose` if available, else a standalone docker-compose binary."""
    if shutil.which("docker"):
        probe = subprocess.run(["docker", "compose", "version"], capture_output=True)
        if probe.returncode == 0:
            return ["docker", "compose"]
    for cand in (shutil.which("docker-compose"), Path.home() / ".cache/pib-tools/docker-compose"):
        if cand and Path(cand).exists():
            return [str(cand)]
    raise RuntimeError("no docker compose found (install docker compose or put docker-compose on PATH)")


def compose_env() -> dict[str, str]:
    env = dict(os.environ)
    env.setdefault("COMPOSE_BAKE", "false")
    if "DOCKER_HOST" not in env and not shutil.which("docker"):
        sock = _podman_socket()
        if sock:
            env["DOCKER_HOST"] = sock
    return env


def compose(
    *args: str,
    check: bool = True,
    capture: bool = False,
    input_text: str | None = None,
    timeout: float | None = None,
) -> subprocess.CompletedProcess[str]:
    cmd = [*compose_cmd(), "-f", str(config.ROOT / "compose.yaml"), *args]
    return subprocess.run(
        cmd,
        env=compose_env(),
        check=check,
        text=True,
        capture_output=capture,
        input=input_text,
        cwd=config.ROOT,
        timeout=timeout,
    )


def up(services: list[str] | None = None, build: bool = True) -> None:
    config.SQL_BUILD_DIR.mkdir(parents=True, exist_ok=True)
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    args = ["up", "-d"]
    if build:
        args.append("--build")
    compose(*args, *(services or []))


def down(volumes: bool = False) -> None:
    # with rootless Podman the first `down` sometimes fails while containers are still stopping; retry once
    args = ("down", *(["-v"] if volumes else []), "--remove-orphans")
    if compose(*args, check=False).returncode != 0:
        time.sleep(5)
        compose(*args)


def running_containers() -> list[str]:
    """Names of all running containers on the host (used to note interference)."""
    cmd = (
        ["docker", "ps", "--format", "{{.Names}}"]
        if shutil.which("docker")
        else [config.CONTAINER_CLI, "ps", "--format", "{{.Names}}"]
    )
    out = subprocess.run(cmd, capture_output=True, text=True, env=compose_env())
    return [n for n in out.stdout.split() if n]


def foreign_containers() -> list[str]:
    return [n for n in running_containers() if not n.startswith("pib-")]


def wait_until(predicate, timeout: float, what: str, interval: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except Exception as exc:  # noqa: BLE001 - services are still starting
            last = exc
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {what}" + (f" (last error: {last})" if last else ""))
