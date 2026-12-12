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


STACK_ENV = config.ROOT / "build" / "stack.env"

# Memory limits (MB) per service; the task manager's follows FLINK_TM_MEM. See compose.yaml.
LIMITS_MB = {"RUSTFS": 256, "POLARIS": 512, "KAFKA": 1024, "JM": 1152, "SPARK": 1536}
TM_LIMIT_EXTRA_MB = 128


def stack_settings(tm_mb: int, swap: bool) -> dict[str, str]:
    """Compose variables for a stack with a task manager of tm_mb and swap allowed or not for its containers."""
    limits = {**LIMITS_MB, "TM": tm_mb + TM_LIMIT_EXTRA_MB}
    out = {"FLINK_TM_MEM": f"{tm_mb}m"}
    for k, mb in limits.items():
        out[f"PIB_{k}_LIMIT"] = f"{mb}m"
        out[f"PIB_{k}_MEMSWAP"] = "-1" if swap else f"{mb}m"
    return out


def write_stack_env(settings: dict[str, str]) -> None:
    """Persist the settings `pib up` used, so later compose calls (down, run spark) see the same config."""
    STACK_ENV.parent.mkdir(parents=True, exist_ok=True)
    STACK_ENV.write_text("".join(f"{k}={v}\n" for k, v in settings.items()))


def read_stack_env() -> dict[str, str]:
    if not STACK_ENV.exists():
        return {}
    return dict(ln.split("=", 1) for ln in STACK_ENV.read_text().splitlines() if "=" in ln)


def compose_env() -> dict[str, str]:
    env = {**read_stack_env(), **os.environ}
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
