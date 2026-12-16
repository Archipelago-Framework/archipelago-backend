import asyncio
import base64
import binascii
import gzip
import json
import logging
import re
import time
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from typing import Any, cast

import anyio
import psycopg
from archipelago import Result
from fastapi import APIRouter, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError

from app import __version__, logs, runner
from app.db import queries
from app.ids import is_run_id, mint_run_id
from app.models import FINISHED_STATUSES, PROGRESS_STATUSES, CreateRun, RenameRun, RunPage, RunStatus, Status
from app.redis_names import ERROR, FINAL, JOB_CONFIG, JOB_RUN_ID, JOB_STREAM, PENDING_RUNS, PHASE, STATUS, UPDATE, clustered_key, runner_logs_key
from app.runner import RunnerRejected, RunnerUnavailable
from app.supervisor import start_supervisor, write_abort

SSE_BLOCK_MS = 2000
KEEPALIVE_SECONDS = 15
RUNS_PAGE_SIZE = 20

STREAM_ID = re.compile(r"^\d+-\d+$")

router = APIRouter()
logger = logging.getLogger(__name__)


# A browser leaving cancels its stream wherever it is; shielded, a read already started finishes and returns its connection cleanly.
async def _read_run(pool: Any, run_id: str) -> RunStatus | None:
    with anyio.CancelScope(shield=True):
        return await queries.get_run(pool, run_id)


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


def _decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        raw = base64.b64decode(cursor + "=" * (-len(cursor) % 4), altchars=b"-_", validate=True)
        value = json.loads(raw)
        if not isinstance(value, dict) or set(value) != {"created_at", "run_id"}:
            raise ValueError
        created_at = datetime.fromisoformat(value["created_at"])
        if created_at.tzinfo is None or created_at.utcoffset() != UTC.utcoffset(created_at) or not is_run_id(value["run_id"]):
            raise ValueError
        return created_at, value["run_id"]
    except (ValueError, TypeError, KeyError, binascii.Error, json.JSONDecodeError) as e:
        raise HTTPException(422, "This page link is invalid.") from e


# Uses Timestamp and Tie-breaker (run_id) for cursor
def _encode_cursor(run: RunStatus) -> str:
    value = json.dumps({"created_at": run.created_at.astimezone(UTC).isoformat(), "run_id": run.run_id}, separators=(",", ":"))
    return base64.urlsafe_b64encode(value.encode()).decode().rstrip("=")


@router.get("/presets")
async def get_presets(request: Request) -> Response:
    try:
        body = await runner.presets(request.app.state.runner)
    except RunnerUnavailable as e:
        logger.warning("runner unreachable", extra={"action": "presets", "reason": e.detail})
        raise HTTPException(502, str(e)) from e
    return Response(body, media_type="application/json")


@router.post("/runs", status_code=202)
async def create_run(body: CreateRun, request: Request) -> RunStatus:
    state: Any = request.app.state
    redis: Redis = state.redis
    run = await queries.insert_run(state.pool, mint_run_id(), body)
    logs.run_id.set(run.run_id)
    logger.info("run created", extra={"run_name": run.run_name, "preset": run.preset, "stream": run.stream, "run_settings": run.run_settings})
    # Enqueue before starting the runner, so a crash in between leaves a waiting job that recovery cleans up.
    # The runner and the worker never create their streams (they write with NOMKSTREAM), so both are created here.
    async with redis.pipeline(transaction=True) as pipe:
        pipe.xadd(
            PENDING_RUNS,
            {JOB_RUN_ID: run.run_id, JOB_STREAM: "true" if run.stream else "false", JOB_CONFIG: run.clustering.model_dump_json()},
        )
        pipe.xgroup_create(runner_logs_key(run.run_id), "created", id="$", mkstream=True)
        pipe.xgroup_destroy(runner_logs_key(run.run_id), "created")
        pipe.xgroup_create(clustered_key(run.run_id), "created", id="$", mkstream=True)
        pipe.xgroup_destroy(clustered_key(run.run_id), "created")
        await pipe.execute()
    try:
        started = await runner.start(state.runner, run.run_id, run.preset, run.run_settings)
    except RunnerRejected as e:
        logger.warning("run rejected", extra={"reason": str(e)})
        await queries.set_failed(state.pool, run.run_id, "runner", str(e))
        # a worker may already hold the job, and the abort makes it let go
        await write_abort(redis, run.run_id, str(e))
        start_supervisor(run.run_id, state.pool, redis, state.runner, runner_done=True, abort_sent=True)
        raise HTTPException(422, str(e)) from e
    except RunnerUnavailable as e:
        logger.warning("runner unreachable", extra={"action": "start", "reason": e.detail})
        await queries.set_failed(state.pool, run.run_id, "runner", str(e))
        await write_abort(redis, run.run_id, str(e))
        # the start may have reached the runner before the error, so the supervisor still polls and cancels it
        start_supervisor(run.run_id, state.pool, redis, state.runner, abort_sent=True)
        raise HTTPException(502, str(e)) from e
    logger.info("run accepted", extra={"runner_state": started.state})
    if started.state == "running":
        await queries.advance_status(state.pool, run.run_id, "running")
        run = run.model_copy(update={"status": "running"})
    start_supervisor(run.run_id, state.pool, redis, state.runner, runner_state=started.state)
    return run


@router.get("/runs", response_model=RunPage)
async def list_runs(
    request: Request,
    status: Status | None = None,
    preset: str | None = None,
    cursor: str | None = None,
) -> RunPage:
    before = _decode_cursor(cursor) if cursor is not None else None
    rows = await queries.list_runs(request.app.state.pool, RUNS_PAGE_SIZE + 1, status, preset, before)
    more = len(rows) > RUNS_PAGE_SIZE
    runs = rows[:RUNS_PAGE_SIZE]
    return RunPage(runs=runs, next_cursor=_encode_cursor(runs[-1]) if more else None)


@router.get("/runs/{run_id}", response_model=RunStatus)
async def get_run(run_id: str, request: Request) -> RunStatus:
    run = await queries.get_run(request.app.state.pool, run_id) if is_run_id(run_id) else None
    if run is None:
        raise HTTPException(404, "This run doesn't exist.")
    return run


@router.patch("/runs/{run_id}", response_model=RunStatus, responses={404: {"description": "Run not found"}})
async def rename_run(run_id: str, body: RenameRun, request: Request) -> RunStatus:
    run = await queries.rename_run(request.app.state.pool, run_id, body.run_name) if is_run_id(run_id) else None
    if run is None:
        raise HTTPException(404, "This run doesn't exist.")
    logger.info("run renamed", extra={"run_id": run_id, "run_name": run.run_name})
    return run


@router.delete(
    "/runs/{run_id}",
    status_code=204,
    responses={404: {"description": "Run not found"}, 409: {"description": "Run is active, cancelling, or awaiting cleanup"}},
)
async def delete_run(run_id: str, request: Request) -> Response:
    state: Any = request.app.state
    if is_run_id(run_id) and await queries.delete_run(state.pool, run_id):
        logger.info("run deleted", extra={"run_id": run_id})
        return Response(status_code=204)
    run = await queries.get_run(state.pool, run_id) if is_run_id(run_id) else None
    if run is None:
        raise HTTPException(404, "This run doesn't exist.")
    if run.status in FINISHED_STATUSES:
        raise HTTPException(409, "This run is still being cleaned up. Try again in a moment.")
    raise HTTPException(
        409, "This run is still cancelling. Try again in a moment." if run.status == "cancelling" else "Cancel the run before deleting it."
    )


@router.post("/runs/{run_id}/cancel", responses={202: {"model": RunStatus}})
async def cancel_run(run_id: str, request: Request, response: Response) -> RunStatus:
    state: Any = request.app.state
    run = await queries.get_run(state.pool, run_id) if is_run_id(run_id) else None
    if run is None:
        raise HTTPException(404, "This run doesn't exist.")
    if run.status in FINISHED_STATUSES:
        return run
    if run.status != "cancelling":
        logger.info("run cancellation requested", extra={"run_id": run_id, "previous_status": run.status})
        await queries.set_cancelling(state.pool, run_id)
    updated = await queries.get_run(state.pool, run_id) or run
    if updated.status == "cancelling":
        response.status_code = 202
    return updated


@router.get("/runs/{run_id}/events")
async def run_events(run_id: str, request: Request) -> StreamingResponse:
    state: Any = request.app.state
    redis: Redis = state.redis
    run = await queries.get_run(state.pool, run_id) if is_run_id(run_id) else None
    if run is None:
        raise HTTPException(404, "This run doesn't exist.")
    last_event_id = request.headers.get("last-event-id", "")
    key = clustered_key(run_id)

    async def stream() -> AsyncGenerator[bytes]:
        status = run.status
        after = last_event_id if STREAM_ID.fullmatch(last_event_id) else "0-0"
        last_output = time.monotonic()
        yield _sse("status", json.dumps({"status": status}).encode())
        if status == "cancelled":
            return
        while not await request.is_disconnected():
            response = await redis.xread({key: after}, block=SSE_BLOCK_MS)
            current = await _read_run(state.pool, run_id)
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
                        current = await _read_run(state.pool, run_id)
                        if current is None:
                            return
                        # Cancellation acknowledgements and late results do not end an unfinished cancellation.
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
                        # a run the backend already failed has no result, so /result would answer 404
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
            # only once the stream is idle, so entries already written go out before the run is reported failed, cancelled or done
            if not response:
                if current.error is not None:
                    yield _sse("error", current.error.model_dump_json().encode())
                    return
                if status in ("done", "cancelled"):
                    return
                if time.monotonic() - last_output >= KEEPALIVE_SECONDS:
                    yield b": keep-alive\n\n"
                    last_output = time.monotonic()

    return StreamingResponse(stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@router.get("/runs/{run_id}/result", responses={200: {"model": Result}})
async def run_result(run_id: str, request: Request) -> Response:
    state: Any = request.app.state
    run = await queries.get_run(state.pool, run_id) if is_run_id(run_id) else None
    if run is None:
        raise HTTPException(404, "This run doesn't exist.")
    body = await queries.get_result_body(state.pool, run_id)
    if body is None:
        raise HTTPException(404, "This run has no result yet.")
    headers = {"Vary": "Accept-Encoding"}
    if "gzip" in request.headers.get("accept-encoding", ""):
        return Response(body, media_type="application/json", headers={**headers, "Content-Encoding": "gzip"})
    return Response(await asyncio.to_thread(gzip.decompress, body), media_type="application/json", headers=headers)


@router.get("/health")
async def health(request: Request) -> JSONResponse:
    state: Any = request.app.state

    async def check_db() -> bool:
        try:
            async with asyncio.timeout(2), state.pool.connection() as conn:
                await conn.execute("SELECT 1")
        except (OSError, TimeoutError, psycopg.Error):
            return False
        return True

    async def check_redis() -> bool:
        try:
            async with asyncio.timeout(2):
                await state.redis.ping()
        except (OSError, TimeoutError, RedisError):
            return False
        return True

    async def check_runner() -> bool:
        try:
            async with asyncio.timeout(2):
                return await runner.health(state.runner)
        except (TimeoutError, RunnerUnavailable):
            return False

    db_ok, redis_ok, runner_ok = await asyncio.gather(check_db(), check_redis(), check_runner())
    ok = db_ok and redis_ok
    ready = ok and runner_ok
    if ready:
        mood = "ᕕ( ᐛ )ᕗ"
        message = "200 OK. We are go for launch."
    elif ok:
        mood = "(-_-) zZ"
        message = "Runner is touching grass somewhere. Past runs are still here though, so Yayy?"
    else:
        mood = "(╯°□°)╯︵ ┻━┻"
        missing = ", ".join(name for name, available in (("Postgres", db_ok), ("Redis", redis_ok), ("runner", runner_ok)) if not available)
        message = f"The dependency graph has become a crime scene. They lowkey dead: {missing}."
    return JSONResponse(
        {
            "status": "ok" if ok else "unavailable",
            "version": __version__,
            "db": db_ok,
            "redis": redis_ok,
            "runner": runner_ok,
            "ready": ready,
            "mood": mood,
            "message": message,
        },
        status_code=200 if ok else 503,
    )
