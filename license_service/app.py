"""A deliberately small, single-seat license service.

Each process owns exactly one seat (capacity defaults to 1) and exposes a
lease/release/recover protocol plus fault-injection controls used by the
booking service and by integration tests.

Fault modes:
  * slow_response_ms - the lease is committed first, then the reply is
    delayed.  A concurrent caller therefore observes the occupied seat while
    the original caller is still waiting.
  * drop_receipt_ms - the lease is committed first, then the response is
    withheld and finally turned into a 504 "receipt lost" reply.  If the
    caller's timeout is shorter than this delay it sees a read timeout; either
    way the seat stays leased until it is released or recovered by holder id.
  * cleanup_delay_ms - delay every return-path endpoint (release / recover /
    lease audit) so shutdown-drain interleavings (one job still verifying while
    another stopped build returns) can be exercised deterministically.
"""

from __future__ import annotations

import asyncio
import logging
import os
import secrets
from datetime import datetime, timezone

from fastapi import FastAPI, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

logger = logging.getLogger("license_service")
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

SERVICE_ID = os.getenv("LICENSE_SERVICE_ID", "synthesis")
FEATURE = os.getenv("LICENSE_FEATURE", SERVICE_ID)
CAPACITY = max(1, int(os.getenv("LICENSE_CAPACITY", "1")))

fault: dict[str, int] = {
    "slow_response_ms": max(0, int(os.getenv("LICENSE_SLOW_RESPONSE_MS", "0"))),
    "drop_receipt_ms": max(0, int(os.getenv("LICENSE_DROP_RECEIPT_MS", "0"))),
    "cleanup_delay_ms": max(0, int(os.getenv("LICENSE_CLEANUP_DELAY_MS", "0"))),
}


async def _cleanup_delay() -> None:
    """Simulate a slow return/audit path.

    The delay happens before any lease mutation, so an in-flight release or
    recovery still leaves the seat visible under its holder while the caller
    is waiting -- the window the booking shutdown drain must survive.
    """
    delay_ms = fault.get("cleanup_delay_ms", 0)
    if delay_ms > 0:
        await asyncio.sleep(delay_ms / 1000)

leases: dict[str, dict] = {}
state_lock = asyncio.Lock()

app = FastAPI(
    title=f"License service: {SERVICE_ID}",
    description="Single-seat license lease manager with fault injection.",
)


class AcquireRequest(BaseModel):
    holder_id: str = Field(..., min_length=1, max_length=256)
    job_id: str | None = Field(default=None, max_length=256)


class RecoverRequest(BaseModel):
    holder_id: str = Field(..., min_length=1, max_length=256)


class FaultUpdate(BaseModel):
    slow_response_ms: int | None = Field(default=None, ge=0, le=3_600_000)
    drop_receipt_ms: int | None = Field(default=None, ge=0, le=3_600_000)
    cleanup_delay_ms: int | None = Field(default=None, ge=0, le=3_600_000)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def age_seconds(acquired_at: str) -> float:
    try:
        acquired = datetime.fromisoformat(acquired_at)
    except ValueError:
        return 0.0
    return round((datetime.now(timezone.utc) - acquired).total_seconds(), 3)


def lease_view(lease: dict) -> dict:
    return {
        "feature": lease["feature"],
        "service_id": lease["service_id"],
        "holder_id": lease["holder_id"],
        "job_id": lease["job_id"],
        "acquired_at": lease["acquired_at"],
        "age_seconds": age_seconds(lease["acquired_at"]),
    }


async def occupied_view() -> list[dict]:
    return [lease_view(lease) for lease in leases.values()]


@app.get("/healthz")
async def healthz() -> dict:
    async with state_lock:
        occupied = len(leases)
    return {
        "status": "ok",
        "service_id": SERVICE_ID,
        "feature": FEATURE,
        "capacity": CAPACITY,
        "occupied": occupied,
    }


@app.get("/seats")
async def seats() -> dict:
    async with state_lock:
        current = list(leases.values())
    return {
        "service_id": SERVICE_ID,
        "feature": FEATURE,
        "capacity": CAPACITY,
        "occupied": len(current),
        "available": max(0, CAPACITY - len(current)),
        "seats": [lease_view(lease) for lease in current],
        "fault": dict(fault),
        "checked_at": now_iso(),
    }


@app.get("/leases")
async def list_leases(holder_id: str | None = Query(default=None)) -> dict:
    """Audit view of every leased seat, optionally filtered by holder.  This is
    what the booking service uses to verify a holder owns no seats."""
    await _cleanup_delay()
    async with state_lock:
        current = list(leases.values())
    if holder_id is not None:
        current = [lease for lease in current if lease["holder_id"] == holder_id]
    return {
        "service_id": SERVICE_ID,
        "feature": FEATURE,
        "capacity": CAPACITY,
        "holder_id": holder_id,
        "count": len(current),
        "leases": [lease_view(lease) for lease in current],
        "checked_at": now_iso(),
    }


@app.post("/leases")
async def acquire(request: AcquireRequest):
    token = secrets.token_urlsafe(24)
    async with state_lock:
        if len(leases) >= CAPACITY:
            occupied = [lease_view(lease) for lease in leases.values()]
            logger.info(
                "DENY holder=%s job=%s: seat occupied", request.holder_id, request.job_id
            )
            return JSONResponse(
                status_code=409,
                content={
                    "code": "seat_unavailable",
                    "service_id": SERVICE_ID,
                    "feature": FEATURE,
                    "holder_id": request.holder_id,
                    "occupied": occupied,
                },
            )
        lease = {
            "token": token,
            "service_id": SERVICE_ID,
            "feature": FEATURE,
            "holder_id": request.holder_id,
            "job_id": request.job_id,
            "acquired_at": now_iso(),
        }
        leases[token] = lease
        slow_ms = fault["slow_response_ms"]
        drop_ms = fault["drop_receipt_ms"]

    logger.info(
        "GRANT holder=%s job=%s token=%s slow=%sms drop=%sms",
        request.holder_id,
        request.job_id,
        token[:8],
        slow_ms,
        drop_ms,
    )

    # The seat is already committed above.  Everything below only delays or
    # loses the reply, which is exactly the failure we want to exercise.
    if drop_ms > 0:
        await asyncio.sleep(drop_ms / 1000)
        logger.info(
            "LOST_RECEIPT holder=%s token=%s remains leased", request.holder_id, token[:8]
        )
        return JSONResponse(
            status_code=504,
            content={
                "code": "receipt_lost",
                "message": "lease was granted but the receipt was lost",
                "service_id": SERVICE_ID,
                "feature": FEATURE,
                "holder_id": request.holder_id,
            },
        )

    if slow_ms > 0:
        await asyncio.sleep(slow_ms / 1000)

    return {
        "token": token,
        "service_id": SERVICE_ID,
        "feature": FEATURE,
        "holder_id": request.holder_id,
        "job_id": request.job_id,
        "acquired_at": lease["acquired_at"],
    }


@app.post("/leases/{token}/release")
async def release(token: str) -> dict:
    await _cleanup_delay()
    async with state_lock:
        lease = leases.pop(token, None)
    if lease is None:
        return {"released": False, "reason": "not_found", "token": token}
    logger.info(
        "RELEASE holder=%s token=%s", lease["holder_id"], token[:8]
    )
    return {"released": True, "lease": lease_view(lease)}


@app.post("/recover")
async def recover(request: RecoverRequest) -> dict:
    """Force-release every seat leased to holder_id, whether or not the
    caller ever received the lease token.  Idempotent."""
    await _cleanup_delay()
    async with state_lock:
        matched = [
            token
            for token, lease in leases.items()
            if lease["holder_id"] == request.holder_id
        ]
        recovered = [leases.pop(token) for token in matched]
    logger.info(
        "RECOVER holder=%s count=%d", request.holder_id, len(recovered)
    )
    return {
        "holder_id": request.holder_id,
        "count": len(recovered),
        "recovered": [lease_view(lease) for lease in recovered],
    }


@app.get("/admin/fault")
async def get_fault() -> dict:
    return {"service_id": SERVICE_ID, "feature": FEATURE, "fault": dict(fault)}


@app.post("/admin/fault")
async def set_fault(update: FaultUpdate) -> dict:
    if update.slow_response_ms is not None:
        fault["slow_response_ms"] = update.slow_response_ms
    if update.drop_receipt_ms is not None:
        fault["drop_receipt_ms"] = update.drop_receipt_ms
    if update.cleanup_delay_ms is not None:
        fault["cleanup_delay_ms"] = update.cleanup_delay_ms
    logger.warning("FAULT set to %s", fault)
    return {"service_id": SERVICE_ID, "feature": FEATURE, "fault": dict(fault)}


@app.post("/admin/release_all")
async def release_all() -> dict:
    """Emergency/demo helper: drop every lease regardless of holder."""
    async with state_lock:
        removed = list(leases.values())
        leases.clear()
    return {
        "released": len(removed),
        "leases": [lease_view(lease) for lease in removed],
    }
