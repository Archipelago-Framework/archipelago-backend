import json
import logging
import re
import time
from collections.abc import AsyncGenerator
from typing import Any, cast
from uuid import UUID

import anyio
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis

from app.auth import CurrentSession
from app.db import auth as auth_db
from app.db import runs
from app.ids import is_run_id
from app.models.runs import FINISHED_STATUSES, PROGRESS_STATUSES, RunStatus, Status
from app.redis_names import ERROR, FINAL, PHASE, STATUS, UPDATE, clustered_key

SSE_BLOCK_MS = 2000
KEEPALIVE_SECONDS = 15  # Idle stream sends Keep Alive so proxies and browsers don't drop the connection
SESSION_CHECK_SECONDS = 10  # A logout ends open streams within the limit
STREAM_ID = re.compile(r"^\d+-\d+$")

router = APIRouter()
logger = logging.getLogger(__name__)


# A browser leaving cancels its stream wherever it is; shielded, a read already started finishes and returns its connection cleanly.
async def _read_run(pool: Any, run_id: str, user_id: UUID) -> RunStatus | None:
    with anyio.CancelScope(shield=True):
        return await runs.get_owned_run(pool, run_id, user_id)


# Whether a stream at status `old` should report `new`: progress only moves forward, and only cancelling can still end as cancelled.
def _advances(old: Status, new: Status) -> bool:
    if new == old or old in FINISHED_STATUSES:
        return False
    if old == "cancelling":
        return new == "cancelled"
    order: list[Status] = [*PROGRESS_STATUSES, "done"]
    return old not in order or new not in order or order.index(new) > order.index(old)


def _sse(event: str, data: bytes, event_id: bytes | None = None) -> bytes:
    head = f"event: {event}\n".encode()
    if event_id is not None:
        head += b"id: " + event_id + b"\n"
    return head + b"data: " + data + b"\n\n"


@router.get("/runs/{run_id}/events")
async def run_events(run_id: str, request: Request, session: CurrentSession) -> StreamingResponse:
    state: Any = request.app.state
    redis: Redis = state.redis
    run = await runs.get_owned_run(state.pool, run_id, session.user_id) if is_run_id(run_id) else None
    if run is None:
        raise HTTPException(404, "This run doesn't exist.")
    last_event_id = request.headers.get("last-event-id", "")
    key = clustered_key(run_id)

    async def stream() -> AsyncGenerator[bytes]:
        status = run.status
        after = last_event_id if STREAM_ID.fullmatch(last_event_id) else "0-0"
        last_output = last_session_check = time.monotonic()
        yield _sse("status", json.dumps({"status": status}).encode())
        if status == "cancelled":
            return
        while not await request.is_disconnected():
            response = await redis.xread({key: after}, block=SSE_BLOCK_MS)
            if time.monotonic() - last_session_check >= SESSION_CHECK_SECONDS:
                if not await auth_db.is_session_active(state.pool, session.id):
                    logger.info("event stream ended", extra={"run_id": run_id, "reason": "session ended"})
                    yield _sse(
                        "auth_required", json.dumps({"detail": "You're not logged in, or your session has expired. Log in to continue."}).encode()
                    )
                    return
                last_session_check = time.monotonic()
            current = await _read_run(state.pool, run_id, session.user_id)
            if current is None:
                return
            if current.status in ("cancelling", "cancelled"):
                if current.status != status:
                    status = current.status
                    last_output = time.monotonic()
                    yield _sse("status", json.dumps({"status": status}).encode())
                for _, entries in response:
                    if entries:
                        after = entries[-1][0].decode()
                if status == "cancelled":
                    return
                if time.monotonic() - last_output >= KEEPALIVE_SECONDS:
                    yield b": keep-alive\n\n"
                    last_output = time.monotonic()
                continue
            for _, entries in response:
                for entry_id, fields in entries:
                    after = entry_id.decode()
                    if status == "cancelling":
                        continue
                    if UPDATE in fields:
                        yield _sse("update", fields[UPDATE], entry_id)
                    elif STATUS in fields:
                        reported = cast(Status, fields[STATUS].decode())
                        if _advances(status, reported):
                            status = reported
                            last_output = time.monotonic()
                            yield _sse("status", json.dumps({"status": status}).encode())
                    elif FINAL in fields or (PHASE in fields and ERROR in fields):
                        current = await _read_run(state.pool, run_id, session.user_id)
                        if current is None:
                            return
                        # A worker's cancellation acknowledgement or a late result doesn't end a cancellation still in progress
                        if current.status in ("cancelling", "cancelled"):
                            if current.status != status:
                                status = current.status
                                yield _sse("status", json.dumps({"status": status}).encode())
                            if status == "cancelled":
                                return
                            continue
                        if FINAL not in fields:
                            yield _sse("error", json.dumps({"phase": fields[PHASE].decode(), "message": fields[ERROR].decode()}).encode())
                            return
                        # A run the backend already failed has no result, so /result would answer 404
                        if current.error is not None:
                            yield _sse("error", current.error.model_dump_json().encode())
                            return
                        yield _sse("final", fields[FINAL], entry_id)
                        return

            moved = _advances(status, current.status)
            if response or moved:
                last_output = time.monotonic()
            if moved:
                status = current.status
                yield _sse("status", json.dumps({"status": status}).encode())
            # Only once the stream is idle, so entries already written go out before the run is reported failed, cancelled or done
            if not response:
                if current.error is not None:
                    yield _sse("error", current.error.model_dump_json().encode())
                    return
                if status in ("done", "cancelled"):
                    return
                if time.monotonic() - last_output >= KEEPALIVE_SECONDS:
                    yield b": keep-alive\n\n"
                    last_output = time.monotonic()

    return StreamingResponse(stream(), media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})
