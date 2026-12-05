"""Chip CI booking service.

A build job declares the license features it needs (``synthesis``,
``timing`` or both).  The job only starts its sample build process after it
holds a seat on every required license service.  Seats are returned as soon
as the process exits.  When a request is refused or its receipt is lost, the
job does not start and this attempt's seats are released/recovered by holder
id on every service it touched.

Seats are acquired one service at a time in a fixed global order.  That keeps
two concurrent jobs from deadlocking with one seat each while still allowing
unrelated services to be used concurrently: a job blocked on a slow service
never holds a global lock that would stop a job needing another service.
"""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import os
import signal
import sys
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

logger = logging.getLogger("booking_service")
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

APP_ROOT = Path(__file__).resolve().parent.parent


def _parse_services() -> dict[str, str]:
    raw = os.getenv("LICENSE_SERVICES")
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError as exc:  # pragma: no cover - config error
            raise RuntimeError(f"LICENSE_SERVICES is not valid JSON: {exc}") from exc
        if not isinstance(parsed, dict) or not parsed:
            raise RuntimeError("LICENSE_SERVICES must be a non-empty JSON object")
        services = {}
        for name, url in parsed.items():
            if not isinstance(name, str) or not name.strip():
                raise RuntimeError("LICENSE_SERVICES contains an invalid name")
            if not isinstance(url, str) or not url.startswith(("http://", "https://")):
                raise RuntimeError(f"LICENSE_SERVICES[{name}] must be an http(s) URL")
            services[name.strip().lower()] = url.rstrip("/")
        return services
    return {
        "synthesis": "http://127.0.0.1:9101",
        "timing": "http://127.0.0.1:9102",
    }


SERVICES = _parse_services()
SERVICE_ORDER: list[str] = list(SERVICES)

ACQUIRE_TIMEOUT = max(0.1, float(os.getenv("LICENSE_TIMEOUT_SECONDS", "5")))
CLEANUP_TIMEOUT = max(0.1, float(os.getenv("CLEANUP_TIMEOUT_SECONDS", "5")))
CLEANUP_SETTLE_SECONDS = max(0.0, float(os.getenv("CLEANUP_SETTLE_SECONDS", "0.4")))
CLEANUP_VERIFY_ATTEMPTS = max(1, int(os.getenv("CLEANUP_VERIFY_ATTEMPTS", "3")))
CLEANUP_RETRY_DELAY = max(0.0, float(os.getenv("CLEANUP_RETRY_DELAY_SECONDS", "0.2")))
MAX_BUILD_LOG_CHARS = max(1024, int(os.getenv("MAX_BUILD_LOG_CHARS", "20000")))
# Maximum time the SIGTERM shutdown drain may spend waiting for job tasks and
# their return sweeps.  Compose's ``stop_grace_period`` must be larger than
# this so Docker does not SIGKILL the booking process mid-return.
SHUTDOWN_DRAIN_SECONDS = max(1.0, float(os.getenv("SHUTDOWN_DRAIN_SECONDS", "30")))
# Grace given to a sample build to exit after SIGTERM to its process group
# before the booking service escalates to SIGKILL and confirms reaping.
BUILD_STOP_GRACE_SECONDS = max(0.5, float(os.getenv("BUILD_STOP_GRACE_SECONDS", "5")))
BUILD_KILL_CONFIRM_SECONDS = max(0.5, float(os.getenv("BUILD_KILL_CONFIRM_SECONDS", "2")))

JOBS: dict[str, dict[str, Any]] = {}
_TASKS: set[asyncio.Task] = set()
# job_id -> its independent sample-build process (used by the shutdown safety
# net; the job coroutine unregisters the process once it has confirmed exit).
_JOB_PROCS: dict[str, asyncio.subprocess.Process] = {}
# Return sweeps currently in flight.  These tasks are created with
# create_task() and are never cancelled by the SIGTERM path; the lifespan
# waits for them explicitly so a return that has started always finishes.
_CLEANUP_TASKS: set[asyncio.Task] = set()
_STATE_LOCK = asyncio.Lock()
# Set once the SIGTERM lifespan teardown starts; observable in logs and useful
# for tests that want to distinguish a shutdown-induced cancellation.
_SHUTDOWN_STARTED = asyncio.Event()


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _duration(start: float) -> float:
    return round(time.monotonic() - start, 3)


class CreateJobRequest(BaseModel):
    name: str | None = Field(default=None, max_length=128)
    features: list[str] = Field(
        ...,
        min_length=1,
        description="License features needed: synthesis, timing, or both.",
    )
    build_seconds: float | None = Field(
        default=None,
        ge=0.05,
        le=3600,
        description=(
            "Optional sample-build duration override in seconds (demo/test "
            "hook).  When omitted the BUILD_SECONDS environment variable wins."
        ),
    )

    @field_validator("features")
    @classmethod
    def _validate_features(cls, value: list[str]) -> list[str]:
        normalized: list[str] = []
        for item in value:
            if not isinstance(item, str):
                raise ValueError("features must be strings")
            feature = item.strip().lower()
            if feature not in SERVICES:
                raise ValueError(
                    f"unknown feature {item!r}; configured features: {SERVICE_ORDER}"
                )
            if feature not in normalized:
                normalized.append(feature)
        if not normalized:
            raise ValueError("features must contain at least one configured feature")
        return normalized


async def _patch(job_id: str, **fields: Any) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        job.update(fields)
        job["updated_at"] = _now()


async def _event(job_id: str, event: str, **detail: Any) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        job["events"].append({"at": _now(), "event": event, "detail": detail})
        job["updated_at"] = _now()


def _public_snapshot(job: dict[str, Any]) -> dict[str, Any]:
    snapshot = copy.deepcopy(job)
    for entry in snapshot.get("acquisition", {}).values():
        entry.pop("token", None)
    return snapshot


def _summary_snapshot(job: dict[str, Any]) -> dict[str, Any]:
    snapshot = _public_snapshot(job)
    snapshot.pop("events", None)
    build = snapshot.get("build", {})
    build.pop("log", None)
    return snapshot


async def _snapshot_job(job_id: str, *, summary: bool = False) -> dict[str, Any] | None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return None
        return _summary_snapshot(job) if summary else _public_snapshot(job)


def _failure_from_outcome(outcome: dict[str, Any]) -> dict[str, Any]:
    kind = outcome["outcome"]
    reason = {
        "denied": "seat_unavailable",
        "receipt_timeout": "receipt_timeout",
        "unavailable": "license_unavailable",
        "error": "license_error",
    }.get(kind, "license_error")
    return {
        "stage": "acquire",
        "reason": reason,
        "service": outcome.get("service"),
        "outcome": kind,
        "message": outcome.get("message"),
        "http_status": outcome.get("http_status"),
        "detail": outcome.get("detail"),
        "at": _now(),
    }


async def _acquire_one(
    client: httpx.AsyncClient, service: str, holder_id: str, job_id: str
) -> dict[str, Any]:
    url = f"{SERVICES[service]}/leases"
    started = time.monotonic()
    try:
        response = await client.post(
            url,
            json={"holder_id": holder_id, "job_id": job_id},
            timeout=httpx.Timeout(ACQUIRE_TIMEOUT),
        )
        latency = round((time.monotonic() - started) * 1000, 1)
        try:
            body = response.json()
        except ValueError:
            body = {"raw": response.text[:2000]}
        base = {"service": service, "latency_ms": latency, "http_status": response.status_code}
        if response.status_code == 200 and isinstance(body, dict) and body.get("token"):
            return {
                **base,
                "outcome": "granted",
                "token": body["token"],
                "acquired_at": body.get("acquired_at"),
                "lease": {
                    "feature": body.get("feature"),
                    "service_id": body.get("service_id"),
                    "holder_id": body.get("holder_id"),
                    "acquired_at": body.get("acquired_at"),
                },
            }
        if response.status_code == 409:
            return {
                **base,
                "outcome": "denied",
                "message": body.get("code", "seat_unavailable")
                if isinstance(body, dict)
                else "seat_unavailable",
                "detail": body,
            }
        if response.status_code == 504:
            return {
                **base,
                "outcome": "receipt_timeout",
                "message": "license service reported a lost receipt",
                "detail": body,
            }
        return {
            **base,
            "outcome": "error",
            "message": f"unexpected HTTP {response.status_code}",
            "detail": body,
        }
    except httpx.ConnectTimeout as exc:
        return {
            "service": service,
            "outcome": "unavailable",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"connect timeout: {exc}",
        }
    except httpx.TimeoutException as exc:
        return {
            "service": service,
            "outcome": "receipt_timeout",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"no receipt within {ACQUIRE_TIMEOUT}s: {type(exc).__name__}",
        }
    except httpx.TransportError as exc:
        return {
            "service": service,
            "outcome": "unavailable",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"transport error: {exc}",
        }
    except httpx.HTTPError as exc:
        return {
            "service": service,
            "outcome": "error",
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "message": f"HTTP client error: {exc}",
        }


async def _append_build_output(job_id: str, text: str) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None or not text:
            return
        build = job["build"]
        build["output_bytes"] += len(text)
        combined = build["log"] + text
        if len(combined) > MAX_BUILD_LOG_CHARS:
            build["log"] = combined[-MAX_BUILD_LOG_CHARS:]
            build["log_truncated"] = True
        else:
            build["log"] = combined
        build["last_output_at"] = _now()
        job["updated_at"] = _now()


async def _terminate_build_process(
    proc: asyncio.subprocess.Process,
    *,
    job_id: str,
    grace_seconds: float = BUILD_STOP_GRACE_SECONDS,
) -> dict[str, Any]:
    """Stop a sample build's whole process group and **confirm** exit.

    The build is started with ``start_new_session=True`` so it is its own
    process group leader; killing the group also stops any children the
    sample script may have spawned.  Seats must not be returned until this
    has observed the process exit (or escalated to SIGKILL and reaped).
    """
    info: dict[str, Any] = {"job_id": job_id, "pid": proc.pid}
    if proc.returncode is not None:
        info.update({"action": "already_exited", "exit_code": proc.returncode})
        return info

    try:
        pgid = os.getpgid(proc.pid)
    except ProcessLookupError:
        info.update({"action": "gone", "exit_code": proc.returncode})
        return info

    try:
        os.killpg(pgid, signal.SIGTERM)
        info["signal"] = "SIGTERM"
        logger.info("job=%s: SIGTERM build process group pgid=%s pid=%s", job_id, pgid, proc.pid)
    except ProcessLookupError:
        info.update({"action": "gone_before_signal", "exit_code": proc.returncode})
        return info

    try:
        await asyncio.wait_for(proc.wait(), timeout=grace_seconds)
        info.update({"action": "terminated", "exit_code": proc.returncode})
        logger.info(
            "job=%s: build exited after SIGTERM pid=%s exit_code=%s",
            job_id, proc.pid, proc.returncode,
        )
        return info
    except asyncio.TimeoutError:
        logger.warning(
            "job=%s: build pid=%s still alive %.1fs after SIGTERM; sending SIGKILL",
            job_id, proc.pid, grace_seconds,
        )

    try:
        os.killpg(pgid, signal.SIGKILL)
        info["escalated"] = "SIGKILL"
    except ProcessLookupError:
        pass
    try:
        await asyncio.wait_for(proc.wait(), timeout=BUILD_KILL_CONFIRM_SECONDS)
    except asyncio.TimeoutError:
        logger.error(
            "job=%s: build pid=%s survived SIGKILL confirmation window", job_id, proc.pid
        )
        info["kill_confirmed"] = False
    info.update({"action": "killed", "exit_code": proc.returncode, "kill_confirmed": True})
    logger.info(
        "job=%s: build force-stopped pid=%s exit_code=%s", job_id, proc.pid, proc.returncode
    )
    return info


async def _update_build(job_id: str, **fields: Any) -> None:
    """Patch fields inside a job's ``build`` record under the state lock."""
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        job["build"].update(fields)
        job["updated_at"] = _now()


async def _run_sample_build(
    job_id: str, features: list[str], build_seconds: float | None = None
) -> dict[str, Any]:
    cmd = [
        sys.executable,
        "-m",
        "booking_service.sample_build",
        "--job-id",
        job_id,
        "--features",
        ",".join(features),
    ]
    if build_seconds is not None:
        cmd.extend(["--seconds", str(build_seconds)])
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join(
        [str(APP_ROOT), env.get("PYTHONPATH", "")]
    ).rstrip(os.pathsep)
    started_at = _now()
    started = time.monotonic()

    proc = await asyncio.create_subprocess_exec(
        *cmd,
        cwd=str(APP_ROOT),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        start_new_session=True,
    )
    _JOB_PROCS[job_id] = proc
    await _patch(
        job_id,
        build={
            "started": True,
            "pid": proc.pid,
            "command": cmd,
            "started_at": started_at,
            "finished_at": None,
            "duration_seconds": None,
            "exit_code": None,
            "log": "",
            "log_truncated": False,
            "output_bytes": 0,
            "last_output_at": None,
        },
    )
    await _event(job_id, "build_started", pid=proc.pid)

    async def pump() -> None:
        assert proc.stdout is not None
        while True:
            chunk = await proc.stdout.read(4096)
            if not chunk:
                break
            await _append_build_output(job_id, chunk.decode("utf-8", "replace"))

    pump_task = asyncio.create_task(pump())
    stop_info: dict[str, Any] | None = None
    try:
        exit_code = await proc.wait()
        await pump_task
    except asyncio.CancelledError:
        # Service is shutting down while the job holds its seats.  Stop the
        # build process group and CONFIRM it has exited before the job's
        # return sweep is allowed to release the seats.
        stop_info = await _terminate_build_process(
            proc, job_id=job_id, grace_seconds=BUILD_STOP_GRACE_SECONDS
        )
        try:
            await asyncio.wait_for(pump_task, timeout=1.0)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            if not pump_task.done():
                pump_task.cancel()
        await _update_build(job_id, shutdown_stop=stop_info)
        raise
    finally:
        if pump_task and not pump_task.done():
            pump_task.cancel()
        _JOB_PROCS.pop(job_id, None)

    result = {
        "started": True,
        "pid": proc.pid,
        "exit_code": exit_code,
        "duration_seconds": _duration(started),
        "started_at": started_at,
        "finished_at": _now(),
    }
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is not None:
            job["build"].update(result)
            job["updated_at"] = _now()
    await _event(job_id, "build_exited", exit_code=exit_code)
    return result


async def _cleanup_attempt(
    client: httpx.AsyncClient,
    services: list[str],
    holder_id: str,
    acquisition: dict[str, dict[str, Any]],
    failure: dict[str, Any] | None,
) -> dict[str, Any]:
    """Release seats we hold tokens for, then recover by holder id on every
    service this attempt touched.  Finally verify the holder owns nothing."""
    started = time.monotonic()
    settle = 0.0
    if failure and failure.get("reason") in {"receipt_timeout", "license_unavailable"}:
        # A request can time out before its grant is committed.  Give the
        # in-flight request a moment before the first recovery sweep.
        settle = CLEANUP_SETTLE_SECONDS
        if settle:
            await asyncio.sleep(settle)

    errors: list[str] = []
    releases: dict[str, Any] = {}
    for service in services:
        entry = acquisition.get(service) or {}
        token = entry.get("token")
        if not token:
            continue
        try:
            response = await client.post(
                f"{SERVICES[service]}/leases/{token}/release",
                timeout=httpx.Timeout(CLEANUP_TIMEOUT),
            )
            body = response.json()
            releases[service] = {
                "http_status": response.status_code,
                "released": bool(body.get("released")) if isinstance(body, dict) else False,
            }
            if response.status_code >= 400:
                errors.append(
                    f"{service}: release returned HTTP {response.status_code}"
                )
        except httpx.HTTPError as exc:
            releases[service] = {"released": False, "error": str(exc)}
            errors.append(f"{service}: release failed: {exc}")

    recovered: dict[str, int] = {}
    for service in services:
        try:
            response = await client.post(
                f"{SERVICES[service]}/recover",
                json={"holder_id": holder_id},
                timeout=httpx.Timeout(CLEANUP_TIMEOUT),
            )
            body = response.json()
            recovered[service] = int(body.get("count", 0)) if isinstance(body, dict) else 0
            if response.status_code >= 400:
                errors.append(
                    f"{service}: recover returned HTTP {response.status_code}"
                )
        except (httpx.HTTPError, ValueError) as exc:
            recovered[service] = -1
            errors.append(f"{service}: recover failed: {exc}")

    remaining: dict[str, int | None] = {service: None for service in services}
    verify_errors: list[str] = []
    attempts_used = 0
    verified = False
    for attempt in range(1, CLEANUP_VERIFY_ATTEMPTS + 1):
        attempts_used = attempt
        verify_errors = []
        for service in services:
            try:
                response = await client.get(
                    f"{SERVICES[service]}/leases",
                    params={"holder_id": holder_id},
                    timeout=httpx.Timeout(CLEANUP_TIMEOUT),
                )
                body = response.json()
                if response.status_code >= 400 or not isinstance(body, dict):
                    remaining[service] = None
                    verify_errors.append(
                        f"{service}: verify returned HTTP {response.status_code}"
                    )
                else:
                    remaining[service] = int(body.get("count", 0))
            except (httpx.HTTPError, ValueError) as exc:
                remaining[service] = None
                verify_errors.append(f"{service}: verify failed: {exc}")

        if all(value == 0 for value in remaining.values()):
            verified = True
            break

        if attempt < CLEANUP_VERIFY_ATTEMPTS:
            for service in services:
                if remaining.get(service) in (None,) or remaining.get(service, 0) > 0:
                    try:
                        await client.post(
                            f"{SERVICES[service]}/recover",
                            json={"holder_id": holder_id},
                            timeout=httpx.Timeout(CLEANUP_TIMEOUT),
                        )
                    except httpx.HTTPError as exc:
                        errors.append(f"{service}: retry recover failed: {exc}")
            await asyncio.sleep(CLEANUP_RETRY_DELAY)

    seats_after: dict[str, Any] = {}
    for service in services:
        try:
            response = await client.get(
                f"{SERVICES[service]}/seats",
                timeout=httpx.Timeout(CLEANUP_TIMEOUT),
            )
            body = response.json()
            seats_after[service] = {
                "http_status": response.status_code,
                "occupied": body.get("occupied") if isinstance(body, dict) else None,
                "capacity": body.get("capacity") if isinstance(body, dict) else None,
                "seats": body.get("seats") if isinstance(body, dict) else None,
            }
        except (httpx.HTTPError, ValueError) as exc:
            seats_after[service] = {"http_status": None, "error": str(exc)}

    ok = verified and not any(value != 0 for value in remaining.values())
    return {
        "ok": ok,
        "holder_id": holder_id,
        "services": services,
        "settle_seconds": settle,
        "released_tokens": releases,
        "recovered": recovered,
        "remaining_after_recover": remaining,
        "verify_attempts": attempts_used,
        "verified_absent": verified,
        "seats_after": seats_after,
        "errors": errors + verify_errors,
        "duration_seconds": _duration(started),
        "checked_at": _now(),
    }


async def _drain_cleanup_sweep(
    client: httpx.AsyncClient,
    *,
    job_id: str,
    services: list[str],
    holder_id: str,
    acquisition: dict[str, dict[str, Any]],
    failure: dict[str, Any] | None,
) -> dict[str, Any]:
    """Run the idempotent return/verify sweep and wait for its result.

    The sweep runs in its own tracked task.  When SIGTERM shutdown cancels the
    owning job task while the sweep is in flight (for example while the sweep
    is settling, recovering a receipt-less lease, or polling ``/leases``),
    ``asyncio.shield`` keeps the sweep alive and this helper keeps waiting for
    it.  The sweep task is never cancelled by the shutdown orchestrator, so a
    return that has started always runs to completion: release known tokens,
    recover by holder id on every touched service, and verify zero occupancy.
    """
    sweep = asyncio.create_task(
        _cleanup_attempt(client, services, holder_id, acquisition, failure),
        name=f"cleanup-sweep:{job_id}",
    )
    _CLEANUP_TASKS.add(sweep)
    sweep.add_done_callback(_CLEANUP_TASKS.discard)

    while True:
        try:
            return await asyncio.shield(sweep)
        except asyncio.CancelledError:
            # The owning job task received a shutdown cancellation.  The
            # shielded sweep is unaffected; wait it out.  A sweep is never
            # cancelled by this code, but if it somehow ended cancelled,
            # rerun the idempotent sweep once.
            if sweep.cancelled():
                logger.warning(
                    "job=%s: cleanup sweep was cancelled; rerunning holder sweep", job_id
                )
                sweep = asyncio.create_task(
                    _cleanup_attempt(client, services, holder_id, acquisition, failure),
                    name=f"cleanup-sweep-retry:{job_id}",
                )
                _CLEANUP_TASKS.add(sweep)
                sweep.add_done_callback(_CLEANUP_TASKS.discard)
                continue
            if sweep.done():
                exc = sweep.exception()
                if exc is not None:
                    raise exc
                return sweep.result()
            try:
                return await sweep
            except asyncio.CancelledError:
                # A second cancellation reached the direct wait; loop and
                # re-shield rather than abort the return.
                continue


async def _execute_job(job_id: str) -> None:
    async with _STATE_LOCK:
        job = JOBS.get(job_id)
        if job is None:
            return
        features = list(job["features"])
        holder_id = job["holder_id"]
        build_seconds = job.get("build_seconds")

    ordered_services = [service for service in SERVICE_ORDER if service in features]
    acquisition: dict[str, dict[str, Any]] = {}
    touched: list[str] = []
    failure: dict[str, Any] | None = None
    build_result: dict[str, Any] | None = None
    cleanup: dict[str, Any] | None = None
    cancelled = False

    await _patch(job_id, status="acquiring", started_at=_now())
    await _event(job_id, "acquiring", services=ordered_services, holder_id=holder_id)

    async with httpx.AsyncClient() as client:
        try:
            for service in ordered_services:
                touched.append(service)
                outcome = await _acquire_one(client, service, holder_id, job_id)
                acquisition[service] = outcome
                await _patch(job_id, acquisition=copy.deepcopy(acquisition))
                if outcome["outcome"] == "granted":
                    await _event(
                        job_id,
                        "seat_acquired",
                        service=service,
                        latency_ms=outcome.get("latency_ms"),
                    )
                else:
                    failure = _failure_from_outcome(outcome)
                    await _event(
                        job_id,
                        "seat_not_acquired",
                        service=service,
                        outcome=outcome["outcome"],
                        http_status=outcome.get("http_status"),
                        message=outcome.get("message"),
                    )
                    break

            if failure is None:
                await _patch(job_id, status="building")
                await _event(
                    job_id,
                    "all_seats_acquired",
                    services=ordered_services,
                )
                build_result = await _run_sample_build(
                    job_id, ordered_services, build_seconds
                )
                if build_result["exit_code"] != 0:
                    failure = {
                        "stage": "build",
                        "reason": "build_failed",
                        "message": f"sample build exited with {build_result['exit_code']}",
                        "exit_code": build_result["exit_code"],
                        "at": _now(),
                    }
        except asyncio.CancelledError:
            # Shutdown or explicit cancellation while acquiring or building:
            # the build runner has already stopped its process group and
            # confirmed exit; the return phase below still runs.
            cancelled = True
            failure = failure or {
                "stage": "internal",
                "reason": "cancelled",
                "message": "booking service stopped while the job was running",
                "at": _now(),
            }
            await _event(job_id, "job_cancelled")
        except Exception as exc:  # defensive: cleanup must still run
            logger.exception("job %s crashed during execution", job_id)
            failure = {
                "stage": "internal",
                "reason": "internal_error",
                "message": f"{type(exc).__name__}: {exc}",
                "at": _now(),
            }
            await _event(
                job_id,
                "job_error",
                message=f"{type(exc).__name__}: {exc}",
            )

        # ---- Return phase: must complete even if SIGTERM cancels us -------
        # The sweep is a shielded tracked task (see _drain_cleanup_sweep), so
        # a cancellation arriving during settle/release/recover/verify cannot
        # abort the return.  The extra handler covers a cancellation that
        # lands while entering the cleaning state.
        try:
            await _patch(job_id, status="cleaning")
            await _event(
                job_id,
                "cleanup_started",
                services=touched,
                holder_id=holder_id,
                had_tokens=[
                    service
                    for service in touched
                    if (acquisition.get(service) or {}).get("token")
                ],
            )
            cleanup = await _drain_cleanup_sweep(
                client,
                job_id=job_id,
                services=touched,
                holder_id=holder_id,
                acquisition=acquisition,
                failure=failure,
            )
        except asyncio.CancelledError:
            cancelled = True
            logger.warning(
                "job=%s: cancellation reached the return phase; draining holder=%s",
                job_id,
                holder_id,
            )
            cleanup = await _drain_cleanup_sweep(
                client,
                job_id=job_id,
                services=touched,
                holder_id=holder_id,
                acquisition=acquisition,
                failure=failure,
            )

        await _event(
            job_id,
            "cleanup_finished",
            ok=cleanup["ok"],
            remaining=cleanup["remaining_after_recover"],
            verified_absent=cleanup["verified_absent"],
        )

        if not cleanup["ok"] and failure is None:
            failure = {
                "stage": "cleanup",
                "reason": "seat_reclaim_incomplete",
                "message": "seats could not be verified as returned",
                "at": _now(),
            }

    if cancelled:
        final_status = "cancelled"
    elif failure is None:
        final_status = "succeeded"
    else:
        final_status = "failed"

    await _patch(
        job_id,
        status=final_status,
        finished_at=_now(),
        failure=failure,
        cleanup=cleanup,
        build_finished=build_result is not None,
        result={
            "ok": failure is None and not cancelled,
            "build_exit_code": build_result["exit_code"] if build_result else None,
            "cleanup_ok": cleanup["ok"],
        },
    )
    await _event(
        job_id,
        "job_finished",
        status=final_status,
        failure_reason=failure.get("reason") if failure else None,
    )
    logger.info(
        "job=%s status=%s features=%s failure=%s cleanup_ok=%s",
        job_id,
        final_status,
        features,
        failure.get("reason") if failure else None,
        cleanup["ok"],
    )
    if cancelled:
        raise asyncio.CancelledError()


async def _run_job(job_id: str) -> None:
    try:
        await _execute_job(job_id)
    except asyncio.CancelledError:
        # _execute_job records status="cancelled" after returning its seats.
        raise
    except Exception as exc:  # pragma: no cover - _execute_job is defensive
        logger.exception("unhandled job error for %s", job_id)
        await _patch(
            job_id,
            status="failed",
            finished_at=_now(),
            failure={
                "stage": "internal",
                "reason": "internal_error",
                "message": f"{type(exc).__name__}: {exc}",
            },
        )


async def _startup_seat_audit() -> None:
    """Log any leases already held on the license services when this booking
    process starts.  After a clean SIGTERM drain the seat tables are empty;
    non-empty tables mean the previous booking died hard (or the services were
    shared) and an operator should inspect holders before submitting jobs."""
    try:
        async with httpx.AsyncClient() as client:
            for service in SERVICE_ORDER:
                try:
                    response = await client.get(
                        f"{SERVICES[service]}/leases",
                        timeout=httpx.Timeout(CLEANUP_TIMEOUT),
                    )
                    body = response.json()
                    leases = body.get("leases", []) if isinstance(body, dict) else []
                    if leases:
                        holders = sorted({lease.get("holder_id") for lease in leases})
                        logger.warning(
                            "startup audit: license service %s already holds %d "
                            "lease(s) under holders=%s (previous booking did not "
                            "drain cleanly)",
                            service,
                            len(leases),
                            holders,
                        )
                    else:
                        logger.info("startup audit: %s has no outstanding leases", service)
                except (httpx.HTTPError, ValueError) as exc:
                    logger.warning("startup audit: cannot query %s leases: %s", service, exc)
    except Exception as exc:  # pragma: no cover - audit must never block startup
        logger.warning("startup audit failed: %s", exc)


async def _shutdown_drain() -> None:
    """SIGTERM shutdown protocol.

    1. Cancel every job task so blocked acquire waits and running builds are
       interrupted promptly.  A build's cancellation handler stops its process
       group and waits for confirmed exit *before* that job's return sweep.
    2. Each job's return sweep runs as a shielded tracked task, so a
       cancellation landing during settle/release/recover/verify cannot abort
       the return.  Jobs drain concurrently -- a job stuck verifying on a
       slow license service does not block another stopped build from
       returning its seats.
    3. Wait for job tasks and then for any tracked sweeps, bounded by
       SHUTDOWN_DRAIN_SECONDS.
    4. Safety-net: stop and confirm any build process still registered.
    """
    _SHUTDOWN_STARTED.set()
    deadline = time.monotonic() + SHUTDOWN_DRAIN_SECONDS
    tasks = [task for task in list(_TASKS) if not task.done()]
    logger.info(
        "booking service stopping (SIGTERM): draining %d job task(s), budget %.1fs",
        len(tasks),
        SHUTDOWN_DRAIN_SECONDS,
    )

    for task in tasks:
        task.cancel()

    if tasks:
        remaining = max(0.1, deadline - time.monotonic())
        _done, pending = await asyncio.wait(tasks, timeout=remaining)
        if pending:
            logger.warning(
                "shutdown drain: %d job task(s) still running after %.1fs: %s",
                len(pending),
                SHUTDOWN_DRAIN_SECONDS,
                [task.get_name() for task in pending],
            )

    # The job tasks normally await their own sweeps; this explicit wait is the
    # backstop for sweeps whose owning task ended first.  Sweep tasks are never
    # cancelled here.
    sweeps = [task for task in list(_CLEANUP_TASKS) if not task.done()]
    if sweeps:
        remaining = max(0.1, deadline - time.monotonic())
        _done, pending_sweeps = await asyncio.wait(sweeps, timeout=remaining)
        for sweep in _done:
            if sweep.cancelled():
                logger.warning("shutdown drain: cleanup sweep %s ended cancelled", sweep.get_name())
            elif sweep.exception() is not None:
                logger.exception(
                    "shutdown drain: cleanup sweep %s raised",
                    sweep.get_name(),
                    exc_info=sweep.exception(),
                )
        if pending_sweeps:
            logger.error(
                "shutdown drain: %d cleanup sweep(s) did not finish within budget: %s",
                len(pending_sweeps),
                [task.get_name() for task in pending_sweeps],
            )

    # Final safety net for build processes whose job coroutine is gone.
    for job_id, proc in list(_JOB_PROCS.items()):
        if proc.returncode is None:
            info = await _terminate_build_process(
                proc, job_id=job_id, grace_seconds=BUILD_STOP_GRACE_SECONDS
            )
            logger.info("shutdown safety-net build stop: %s", info)
        else:
            _JOB_PROCS.pop(job_id, None)

    # Report the final seat state through the existing license APIs so the
    # shutdown log shows whether every holder was reclaimed.
    try:
        async with httpx.AsyncClient() as client:
            for service in SERVICE_ORDER:
                try:
                    response = await client.get(
                        f"{SERVICES[service]}/seats",
                        timeout=httpx.Timeout(CLEANUP_TIMEOUT),
                    )
                    body = response.json()
                    holders = [
                        seat.get("holder_id") for seat in body.get("seats", [])
                    ] if isinstance(body, dict) else []
                    logger.info(
                        "shutdown seat audit: %s occupied=%s holders=%s",
                        service,
                        body.get("occupied") if isinstance(body, dict) else "?",
                        holders,
                    )
                except (httpx.HTTPError, ValueError) as exc:
                    logger.error("shutdown seat audit: %s unreachable: %s", service, exc)
    except Exception as exc:  # pragma: no cover - audit must not mask shutdown
        logger.warning("shutdown seat audit failed: %s", exc)

    logger.info("booking shutdown drain complete")


@asynccontextmanager
async def lifespan(_: FastAPI):
    logger.info(
        "booking service ready: services=%s timeout=%.1fs drain=%.1fs",
        SERVICES,
        ACQUIRE_TIMEOUT,
        SHUTDOWN_DRAIN_SECONDS,
    )
    await _startup_seat_audit()
    yield
    await _shutdown_drain()
    logger.info("booking service stopped")


app = FastAPI(
    title="Chip CI booking service",
    description=(
        "Book one seat per required license feature, run the sample build "
        "process, then return the seats.  Seats are recovered on failure."
    ),
    lifespan=lifespan,
)


@app.get("/healthz")
async def healthz() -> dict[str, Any]:
    async with _STATE_LOCK:
        active = [
            job_id
            for job_id, job in JOBS.items()
            if job["status"] in {"queued", "acquiring", "building", "cleaning"}
        ]
    return {
        "status": "ok",
        "services": SERVICES,
        "acquire_timeout_seconds": ACQUIRE_TIMEOUT,
        "jobs": len(JOBS),
        "active_jobs": active,
        "checked_at": _now(),
    }


@app.post("/jobs", status_code=202)
async def create_job(request: CreateJobRequest) -> JSONResponse:
    job_id = (
        "job-"
        + datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        + "-"
        + uuid.uuid4().hex[:8]
    )
    ordered = [service for service in SERVICE_ORDER if service in request.features]
    record = {
        "job_id": job_id,
        "name": request.name,
        "features": ordered,
        "holder_id": job_id,
        "build_seconds": request.build_seconds,
        "status": "queued",
        "created_at": _now(),
        "updated_at": _now(),
        "started_at": None,
        "finished_at": None,
        "failure": None,
        "acquisition": {},
        "build": {
            "started": False,
            "pid": None,
            "command": None,
            "started_at": None,
            "finished_at": None,
            "duration_seconds": None,
            "exit_code": None,
            "log": "",
            "log_truncated": False,
            "output_bytes": 0,
            "last_output_at": None,
        },
        "cleanup": None,
        "result": None,
        "events": [{"at": _now(), "event": "job_created", "detail": {"features": ordered}}],
    }
    async with _STATE_LOCK:
        JOBS[job_id] = record
    task = asyncio.create_task(_run_job(job_id), name=f"job:{job_id}")
    _TASKS.add(task)
    task.add_done_callback(_TASKS.discard)
    snapshot = await _snapshot_job(job_id)
    return JSONResponse(status_code=202, content=snapshot)


@app.get("/jobs")
async def list_jobs(
    status: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=1000),
) -> dict[str, Any]:
    async with _STATE_LOCK:
        jobs = list(JOBS.values())
    if status:
        jobs = [job for job in jobs if job["status"] == status]
    jobs.sort(key=lambda job: job["created_at"], reverse=True)
    return {
        "count": len(jobs),
        "returned": min(len(jobs), limit),
        "jobs": [_summary_snapshot(job) for job in jobs[:limit]],
    }


@app.get("/jobs/{job_id}")
async def get_job(job_id: str) -> dict[str, Any]:
    snapshot = await _snapshot_job(job_id)
    if snapshot is None:
        raise HTTPException(status_code=404, detail=f"unknown job {job_id}")
    return snapshot


async def _fetch_seat_view(
    client: httpx.AsyncClient, service: str
) -> dict[str, Any]:
    url = f"{SERVICES[service]}/seats"
    started = time.monotonic()
    try:
        response = await client.get(url, timeout=httpx.Timeout(ACQUIRE_TIMEOUT))
        latency = round((time.monotonic() - started) * 1000, 1)
        try:
            body = response.json()
        except ValueError:
            body = None
        if response.status_code != 200 or not isinstance(body, dict):
            return {
                "service": service,
                "url": url,
                "reachable": False,
                "http_status": response.status_code,
                "latency_ms": latency,
                "error": "unexpected response",
                "body": body,
            }
        return {
            "service": service,
            "url": url,
            "reachable": True,
            "http_status": response.status_code,
            "latency_ms": latency,
            "service_id": body.get("service_id"),
            "feature": body.get("feature"),
            "capacity": body.get("capacity"),
            "occupied": body.get("occupied"),
            "available": body.get("available"),
            "seats": body.get("seats"),
            "fault": body.get("fault"),
            "checked_at": body.get("checked_at"),
        }
    except httpx.HTTPError as exc:
        return {
            "service": service,
            "url": url,
            "reachable": False,
            "latency_ms": round((time.monotonic() - started) * 1000, 1),
            "error": f"{type(exc).__name__}: {exc}",
        }


@app.get("/seats")
async def seats() -> dict[str, Any]:
    """Actual seat occupancy as reported by every license service."""
    async with httpx.AsyncClient() as client:
        views = await asyncio.gather(
            *(_fetch_seat_view(client, service) for service in SERVICE_ORDER)
        )
    all_reachable = all(view["reachable"] for view in views)
    total_capacity = sum(
        view["capacity"] for view in views if view.get("capacity") is not None
    )
    total_occupied = sum(
        view["occupied"] for view in views if view.get("occupied") is not None
    )
    return {
        "checked_at": _now(),
        "all_reachable": all_reachable,
        "total_capacity": total_capacity,
        "total_occupied": total_occupied,
        "services": {view["service"]: view for view in views},
    }


@app.get("/services")
async def services() -> dict[str, Any]:
    async def probe(service: str) -> dict[str, Any]:
        url = f"{SERVICES[service]}/healthz"
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    url, timeout=httpx.Timeout(ACQUIRE_TIMEOUT)
                )
            return {
                "service": service,
                "url": url,
                "reachable": response.status_code == 200,
                "http_status": response.status_code,
                "body": response.json() if response.status_code == 200 else None,
            }
        except (httpx.HTTPError, ValueError) as exc:
            return {
                "service": service,
                "url": url,
                "reachable": False,
                "error": f"{type(exc).__name__}: {exc}",
            }

    probes = await asyncio.gather(*(probe(service) for service in SERVICE_ORDER))
    return {
        "checked_at": _now(),
        "all_reachable": all(item["reachable"] for item in probes),
        "services": {item["service"]: item for item in probes},
    }
