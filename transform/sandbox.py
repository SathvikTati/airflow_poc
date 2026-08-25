"""Isolated execution of user-authored transformation code.

Registry functions are arbitrary Python written through the UI, so they are never
executed in the Airflow process. Each batch runs in a throwaway container with:

    no network            --network none
    memory cap            --memory / --memory-swap (no swap escape)
    CPU cap               --cpus
    process cap           --pids-limit
    read-only rootfs      --read-only + a small noexec tmpfs for /tmp
    no privileges         --cap-drop ALL, --security-opt no-new-privileges
    unprivileged user     --user 65534:65534 (nobody)
    wall-clock timeout    container killed and removed

The payload is handed over on a read-only bind mount and the result comes back on
stdout, so the sandbox needs no network and no writable path.

Known trade-off: reaching the Docker daemon means mounting /var/run/docker.sock
into the Airflow container, which is root-equivalent on the host. That is the same
compromise Airflow's own DockerOperator makes. A production deployment would put
this behind a broker process holding the socket, or use a rootless/remote daemon.
"""
from __future__ import annotations

import json
import os
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional

from utils.logging import get_logger

log = get_logger("transform.sandbox")

# Applies the chain to every value. Nulls pass through untouched so a function
# like `value.strip()` is not handed a None it never expected.
_RUNNER = r"""
import json, sys, traceback

try:
    payload = json.load(open(sys.argv[1]))
    functions = {}
    for key, code in payload["functions"].items():
        namespace = {}
        exec(compile(code, "<" + key + ">", "exec"), namespace)
        candidate = namespace.get(key)
        if not callable(candidate):
            raise TypeError("'" + key + "' does not define a callable named " + key)
        functions[key] = candidate

    results = []
    for index, value in enumerate(payload["values"]):
        current = value
        for key in payload["chain"]:
            if current is None:
                break
            try:
                current = functions[key](current)
            except Exception as exc:
                raise RuntimeError(
                    "operation '" + key + "' failed on row " + str(index)
                    + " (value=" + repr(value) + "): " + str(exc)
                )
        results.append(current)
    sys.stdout.write(json.dumps({"values": results}, default=str))
except Exception as exc:
    sys.stdout.write(json.dumps({
        "error": str(exc),
        "traceback": traceback.format_exc(limit=3),
    }))
    sys.exit(1)
"""


class SandboxError(RuntimeError):
    """Raised when sandboxed code fails, times out, or cannot be isolated."""


@dataclass
class SandboxLimits:
    image: str = os.environ.get("ETL_SANDBOX_IMAGE", "python:3.12-alpine")
    timeout_seconds: int = int(os.environ.get("ETL_SANDBOX_TIMEOUT", "30"))
    memory: str = os.environ.get("ETL_SANDBOX_MEMORY", "256m")
    cpus: float = float(os.environ.get("ETL_SANDBOX_CPUS", "0.5"))
    pids: int = int(os.environ.get("ETL_SANDBOX_PIDS", "64"))

    def describe(self) -> str:
        return (f"image={self.image} timeout={self.timeout_seconds}s "
                f"memory={self.memory} cpus={self.cpus} pids={self.pids} network=none")


class DockerSandbox:
    """Runs a chain of registry functions over a list of values."""

    def __init__(self, limits: Optional[SandboxLimits] = None) -> None:
        self.limits = limits or SandboxLimits()
        # Written inside the Airflow container; mounted into the sandbox from the
        # equivalent host path, because the sandbox is a sibling container.
        self.exchange_dir = Path(
            os.environ.get("ETL_SANDBOX_DIR", "/opt/project/data/work/sandbox")
        )
        self.host_exchange_dir = os.environ.get("ETL_SANDBOX_HOST_DIR")

    # -- availability ------------------------------------------------------
    def available(self) -> bool:
        try:
            self._client().ping()
            return True
        except Exception as exc:
            log.debug("Docker sandbox unavailable: %s", exc)
            return False

    def _client(self):
        import docker

        return docker.from_env()

    # -- execution ---------------------------------------------------------
    def run_chain(self, chain: List[str], functions: Dict[str, str],
                  values: List[Any]) -> List[Any]:
        """Apply ``chain`` to every value inside one throwaway container."""
        if not chain:
            return list(values)
        missing = [key for key in chain if key not in functions]
        if missing:
            raise SandboxError(f"No source available for function(s): {missing}")
        if not values:
            return []

        payload = {"functions": {k: functions[k] for k in chain},
                   "chain": list(chain), "values": list(values)}
        return self._execute(payload, chain)

    def _execute(self, payload: Dict[str, Any], chain: List[str]) -> List[Any]:
        import docker

        client = self._client()
        self.exchange_dir.mkdir(parents=True, exist_ok=True)
        name = f"payload_{uuid.uuid4().hex}.json"
        path = self.exchange_dir / name
        path.write_text(json.dumps(payload, default=str), encoding="utf-8")
        # Readable by the unprivileged user inside the container.
        path.chmod(0o644)

        mount_source = self.host_exchange_dir or str(self.exchange_dir)
        container = None
        try:
            container = client.containers.create(
                image=self.limits.image,
                command=["python", "-c", _RUNNER, f"/sandbox/{name}"],
                # --- isolation ---
                network_mode="none",
                mem_limit=self.limits.memory,
                memswap_limit=self.limits.memory,   # no swap escape hatch
                nano_cpus=int(self.limits.cpus * 1_000_000_000),
                pids_limit=self.limits.pids,
                read_only=True,
                tmpfs={"/tmp": "size=16m,noexec,nosuid,nodev"},
                cap_drop=["ALL"],
                security_opt=["no-new-privileges"],
                user="65534:65534",
                volumes={mount_source: {"bind": "/sandbox", "mode": "ro"}},
                working_dir="/tmp",
                environment={"PYTHONDONTWRITEBYTECODE": "1", "HOME": "/tmp"},
                labels={"etl-sandbox": "1"},
            )
            log.info("Sandbox running %s over %d value(s) [%s]",
                     " -> ".join(chain), len(payload["values"]), self.limits.describe())
            container.start()
            try:
                outcome = container.wait(timeout=self.limits.timeout_seconds)
            except Exception as exc:
                container.kill()
                raise SandboxError(
                    f"Sandboxed transformation {' -> '.join(chain)} exceeded "
                    f"{self.limits.timeout_seconds}s and was killed ({type(exc).__name__})"
                ) from exc

            stdout = container.logs(stdout=True, stderr=False).decode("utf-8", "replace")
            stderr = container.logs(stdout=False, stderr=True).decode("utf-8", "replace")
            status = outcome.get("StatusCode", 1) if isinstance(outcome, dict) else 1

            result = self._parse(stdout, stderr, status, chain)
            return result
        except docker.errors.ImageNotFound as exc:
            raise SandboxError(
                f"Sandbox image '{self.limits.image}' is not present. "
                f"Pull it once with: docker pull {self.limits.image}"
            ) from exc
        except docker.errors.DockerException as exc:
            raise SandboxError(
                "Cannot reach the Docker daemon to isolate user code. Mount "
                "/var/run/docker.sock into the Airflow container. User code is "
                f"never executed in-process, so the run fails instead. ({exc})"
            ) from exc
        finally:
            if container is not None:
                try:
                    container.remove(force=True)
                except Exception as exc:
                    log.debug("Could not remove sandbox container: %s", exc)
            try:
                path.unlink()
            except OSError:
                pass

    @staticmethod
    def _parse(stdout: str, stderr: str, status: int, chain: List[str]) -> List[Any]:
        text = (stdout or "").strip()
        if not text:
            raise SandboxError(
                f"Sandboxed transformation {' -> '.join(chain)} produced no output "
                f"(exit={status}, stderr={stderr.strip()[:400]})"
            )
        try:
            parsed = json.loads(text)
        except ValueError as exc:
            raise SandboxError(
                f"Sandbox returned invalid JSON (exit={status}): {text[:400]}"
            ) from exc

        if "error" in parsed:
            raise SandboxError(
                f"Sandboxed transformation {' -> '.join(chain)} failed: "
                f"{parsed['error']}"
            )
        if status != 0:
            raise SandboxError(
                f"Sandboxed transformation {' -> '.join(chain)} exited {status}"
            )
        return parsed.get("values", [])


def cleanup_sandbox_containers() -> int:
    """Remove any stray sandbox containers (belt and braces after failures)."""
    try:
        import docker

        client = docker.from_env()
        stray = client.containers.list(all=True, filters={"label": "etl-sandbox=1"})
        for container in stray:
            container.remove(force=True)
        if stray:
            log.info("Removed %d stray sandbox container(s)", len(stray))
        return len(stray)
    except Exception as exc:
        log.debug("Sandbox cleanup skipped: %s", exc)
        return 0
