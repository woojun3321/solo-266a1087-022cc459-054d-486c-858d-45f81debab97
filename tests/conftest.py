"""Integration test harness: starts real license + booking service processes.

Each test gets a fresh stack on ephemeral ports so seat state never leaks
between cases.
"""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class Stack:
    def __init__(
        self,
        *,
        build_seconds: float = 2.0,
        acquire_timeout: float = 3.0,
        cleanup_settle: float = 0.5,
        booking_env: dict[str, str] | None = None,
    ) -> None:
        self.procs: list[subprocess.Popen] = []
        self.logs: list[tuple[str, Path]] = []
        self.synthesis_port = _free_port()
        self.timing_port = _free_port()
        self.booking_port = _free_port()
        self.client = httpx.Client(timeout=30.0)
        self._build_seconds = build_seconds
        self._acquire_timeout = acquire_timeout
        self._cleanup_settle = cleanup_settle
        self._booking_env = booking_env or {}

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> "Stack":
        tmp = Path(os.environ.get("PYTEST_TMPDIR", "/tmp")) / "ci-booking-logs"
        tmp.mkdir(parents=True, exist_ok=True)
        self._spawn(
            "synthesis",
            "license_service.app:app",
            {
                "LICENSE_SERVICE_ID": "synthesis",
                "LICENSE_FEATURE": "synthesis",
                "LICENSE_CAPACITY": "1",
            },
            self.synthesis_port,
            tmp,
        )
        self._spawn(
            "timing",
            "license_service.app:app",
            {
                "LICENSE_SERVICE_ID": "timing",
                "LICENSE_FEATURE": "timing",
                "LICENSE_CAPACITY": "1",
            },
            self.timing_port,
            tmp,
        )
        booking_env = {
            "LICENSE_SERVICES": (
                f'{{"synthesis": "http://127.0.0.1:{self.synthesis_port}", '
                f'"timing": "http://127.0.0.1:{self.timing_port}"}}'
            ),
            "LICENSE_TIMEOUT_SECONDS": str(self._acquire_timeout),
            "CLEANUP_TIMEOUT_SECONDS": "2",
            "CLEANUP_SETTLE_SECONDS": str(self._cleanup_settle),
            "CLEANUP_VERIFY_ATTEMPTS": "3",
            "CLEANUP_RETRY_DELAY_SECONDS": "0.1",
            "BUILD_SECONDS": str(self._build_seconds),
            "PYTHONPATH": str(ROOT),
            **self._booking_env,
        }
        self._spawn("booking", "booking_service.app:app", booking_env, self.booking_port, tmp)
        self._wait_healthy()
        return self

    def _spawn(
        self, name: str, module: str, env_extra: dict[str, str], port: int, tmp: Path
    ) -> None:
        env = {**os.environ, **env_extra}
        log_path = tmp / f"{name}-{port}.log"
        log = log_path.open("w")
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                module,
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
            ],
            cwd=ROOT,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.procs.append(proc)
        self.logs.append((name, log_path))

    def _wait_healthy(self, timeout: float = 20.0) -> None:
        deadline = time.monotonic() + timeout
        for url in (self.synthesis_url, self.timing_url, self.booking_url):
            while True:
                try:
                    response = self.client.get(f"{url}/healthz", timeout=1.0)
                    if response.status_code == 200:
                        break
                except httpx.HTTPError:
                    pass
                if time.monotonic() > deadline:
                    self.dump_logs()
                    raise RuntimeError(f"{url} did not become healthy")
                time.sleep(0.1)

    def dump_logs(self) -> None:
        for name, path in self.logs:
            print(f"===== {name} ({path}) =====")
            try:
                print(path.read_text()[-4000:])
            except OSError:
                pass

    def close(self) -> None:
        for proc in self.procs:
            if proc.poll() is None:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                except (ProcessLookupError, PermissionError):
                    pass
        for proc in self.procs:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
        self.client.close()

    # -- endpoints ---------------------------------------------------------
    @property
    def synthesis_url(self) -> str:
        return f"http://127.0.0.1:{self.synthesis_port}"

    @property
    def timing_url(self) -> str:
        return f"http://127.0.0.1:{self.timing_port}"

    @property
    def booking_url(self) -> str:
        return f"http://127.0.0.1:{self.booking_port}"

    def license_url(self, feature: str) -> str:
        return self.synthesis_url if feature == "synthesis" else self.timing_url

    # -- helpers -----------------------------------------------------------
    def set_fault(self, feature: str, **fault: int) -> dict:
        response = self.client.post(
            f"{self.license_url(feature)}/admin/fault", json=fault
        )
        response.raise_for_status()
        return response.json()["fault"]

    def seats(self) -> dict:
        response = self.client.get(f"{self.booking_url}/seats")
        response.raise_for_status()
        return response.json()

    def seat_summary(self) -> dict[str, dict]:
        view = self.seats()
        return {
            feature: {
                "occupied": item.get("occupied"),
                "available": item.get("available"),
                "holders": [
                    seat["holder_id"] for seat in (item.get("seats") or [])
                ],
                "fault": item.get("fault"),
            }
            for feature, item in view["services"].items()
        }

    def direct_leases(self, feature: str, holder_id: str) -> list[dict]:
        response = self.client.get(
            f"{self.license_url(feature)}/leases", params={"holder_id": holder_id}
        )
        response.raise_for_status()
        return response.json()["leases"]

    def create_job(self, features: list[str], name: str | None = None) -> dict:
        response = self.client.post(
            f"{self.booking_url}/jobs",
            json={"features": features, "name": name},
        )
        assert response.status_code == 202, response.text
        return response.json()

    def get_job(self, job_id: str) -> dict:
        response = self.client.get(f"{self.booking_url}/jobs/{job_id}")
        assert response.status_code == 200, response.text
        return response.json()

    def wait_terminal(self, job_id: str, timeout: float = 25.0) -> dict:
        terminal = {"succeeded", "failed", "cancelled"}
        deadline = time.monotonic() + timeout
        while True:
            job = self.get_job(job_id)
            if job["status"] in terminal:
                return job
            if time.monotonic() > deadline:
                self.dump_logs()
                raise AssertionError(f"job {job_id} stuck in {job['status']}")
            time.sleep(0.1)

    def wait_status(self, job_id: str, status: str, timeout: float = 10.0) -> dict:
        deadline = time.monotonic() + timeout
        while True:
            job = self.get_job(job_id)
            if job["status"] == status:
                return job
            if time.monotonic() > deadline:
                raise AssertionError(
                    f"job {job_id} never reached {status} (now {job['status']})"
                )
            time.sleep(0.05)

    def wait_occupied(self, feature: str, occupied: int, timeout: float = 10.0) -> dict:
        deadline = time.monotonic() + timeout
        while True:
            summary = self.seat_summary()[feature]
            if summary["occupied"] == occupied:
                return summary
            if time.monotonic() > deadline:
                raise AssertionError(
                    f"{feature} never reached occupied={occupied}: {summary}"
                )
            time.sleep(0.05)


@pytest.fixture()
def stack_factory():
    stacks: list[Stack] = []

    def make(**kwargs) -> Stack:
        item = Stack(**kwargs).start()
        stacks.append(item)
        return item

    try:
        yield make
    finally:
        for item in stacks:
            item.close()


@pytest.fixture()
def stack(stack_factory):
    return stack_factory()
