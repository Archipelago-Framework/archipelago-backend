import json
import logging
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from typing import Any

import redis
from archipelago import ClusteringError, ClusterStream, Config, Result, cluster_run

from app import logs
from app.logs import setup_logging
from app.redis_names import (
    ABORT,
    ANALYSING,
    CLUSTERING,
    COVERS,
    DATA,
    ERROR,
    EVENT,
    FINAL,
    KIND,
    PHASE,
    ROW,
    STATUS,
    UPDATE,
    clustered_key,
    runner_logs_key,
)

UPDATE_INTERVAL_SECONDS = 1
PROGRESS_LOG_SECONDS = 30
IDLE_TIMEOUT_SECONDS = 900
READ_COUNT = 10_000

log = logging.getLogger(__name__)

type Entry = tuple[bytes, dict[bytes, bytes]]


@dataclass
class Chunk:
    rows: list[dict[str, Any]] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    last_id: bytes = b"0-0"
    ended: bool = False
    full: bool = False
    failure: str | None = None


# Splits entries into rows and events, stopping at the first terminator (abort, or run_end).
def split(entries: list[Entry]) -> Chunk:
    chunk = Chunk()
    for entry_id, fields in entries:
        chunk.last_id = entry_id
        kind = fields[KIND]
        data = json.loads(fields[DATA])
        if kind == ABORT:
            chunk.failure = data["error"]
            break
        if kind == ROW:
            chunk.rows.append(data)
        elif kind == EVENT:
            chunk.events.append(data)
            if data.get("type") == "run_end":
                reason = data.get("termination_reason")
                if reason == "aborted":
                    chunk.failure = "Run cancelled."
                elif reason == "time_limit":
                    chunk.failure = data.get("error") or "The run hit the runner's time limit."
                elif reason == "error":
                    chunk.failure = data.get("error") or "Runner reported the run as failed without an error message."
                else:
                    chunk.ended = True
                break
    return chunk


class RunnerFailed(Exception):
    pass


# Yields runner_logs after `after` as chunks, up to and including the one with the normal run_end.
# Raises RunnerFailed when the runner failed or, once logs have started, they stop for too long.
def chunks(r: redis.Redis, run_id: str, after: bytes, last_entry: float | None) -> Iterator[Chunk]:
    while True:
        response = r.xread({runner_logs_key(run_id): after}, count=READ_COUNT, block=1000)  # ms
        if not response:
            if last_entry is not None and time.monotonic() - last_entry > IDLE_TIMEOUT_SECONDS:
                raise RunnerFailed("The runner stopped sending updates, so the run was stopped.")
            continue
        last_entry = time.monotonic()
        chunk = split(response[0][1])
        chunk.full = len(response[0][1]) == READ_COUNT
        if chunk.failure is not None:
            raise RunnerFailed(chunk.failure)
        yield chunk
        if chunk.ended:
            return
        after = chunk.last_id


# The API creates the clustered stream with the run, so a missing one means the run is already finished and cleaned up.
def write(r: redis.Redis, run_id: str, fields: dict[bytes, bytes | str]) -> bool:
    if r.xadd(clustered_key(run_id), fields, nomkstream=True) is None:
        log.info("job output dropped", extra={"reason": "run was deleted or expired"})
        return False
    return True


def write_error(r: redis.Redis, run_id: str, phase: str, message: str) -> None:
    write(r, run_id, {PHASE: phase, ERROR: message})


# A spawned process starts without the worker's logging setup or Redis connection.
def run_child(url: str, name: str, run_id: str, stream: bool, config_json: bytes) -> None:
    setup_logging("worker", worker=name)
    logs.run_id.set(run_id)
    try:
        run_job(redis.Redis.from_url(url, decode_responses=False, socket_timeout=30), run_id, stream, config_json)
    except Exception:
        # Logged here so the traceback is one structured record; the worker sees the exit code and leaves the job for re-claim.
        log.exception("job crashed")
        sys.exit(1)


# What the last update covered, looking back past status entries, which carry none; None before the first update.
# Pages are small because updates can be large and only a few status entries follow the last one.
def last_covers(r: redis.Redis, run_id: str, last: Entry) -> bytes | None:
    entry_id, fields = last
    while COVERS not in fields:
        page = r.xrevrange(clustered_key(run_id), b"(" + entry_id, "-", count=4)
        for entry_id, fields in page:
            if COVERS in fields:
                break
        if not page:
            return None
    return fields[COVERS]


def run_job(r: redis.Redis, run_id: str, stream: bool, config_json: bytes) -> None:
    config = Config.model_validate_json(config_json)
    if not r.exists(clustered_key(run_id)):
        log.info("job skipped", extra={"reason": "run already finished and cleaned up"})
        return
    last = r.xrevrange(clustered_key(run_id), count=1)
    # A final or error entry means an earlier delivery already finished this job
    if last and (FINAL in last[0][1] or ERROR in last[0][1]):
        log.info("job skipped", extra={"reason": "an earlier delivery already finished it"})
        return
    log.info("clustering started", extra={"mode": "stream" if stream else "batch", "config": config.model_dump(mode="json")})
    try:
        if stream:
            run_streamed(r, run_id, config, last_covers(r, run_id, last[0]) if last else None)
        else:
            run_batch(r, run_id, config)
    except (RunnerFailed, ClusteringError) as e:
        phase = "runner" if isinstance(e, RunnerFailed) else "clustering"
        log.warning("job failed", extra={"phase": phase, "reason": str(e)})
        write_error(r, run_id, phase, str(e))


# start is when the runner's logs were complete, so the final clustering time includes their last batch.
def finish(r: redis.Redis, run_id: str, compute: Callable[[Callable[[], None]], Result], start: float) -> None:
    analysing_at = start

    def on_analysing() -> None:
        nonlocal analysing_at
        analysing_at = time.monotonic()
        log.info("analysis started", extra={"final_clustering_seconds": round(analysing_at - start, 1)})
        write(r, run_id, {STATUS: ANALYSING})

    body = compute(on_analysing).model_dump_json()
    if write(r, run_id, {FINAL: body}):
        log.info("result ready", extra={"bytes": len(body), "analysing_seconds": round(time.monotonic() - analysing_at, 1)})


def run_streamed(r: redis.Redis, run_id: str, config: Config, covers: bytes | None) -> None:
    cs = ClusterStream(config)
    after = b"0-0"
    ended = False
    last_entry: float | None = None
    if covers is not None:
        # Crash recovery: rebuild the state from the logs already clustered, in pages of READ_COUNT, writing nothing
        start: str | bytes = "-"
        replayed = 0
        while True:
            page = r.xrange(runner_logs_key(run_id), start, covers, count=READ_COUNT)
            chunk = split(page)
            cs.cluster(chunk.rows, chunk.events)
            replayed += len(chunk.rows)
            ended = ended or chunk.ended
            if len(page) < READ_COUNT:
                break
            start = b"(" + page[-1][0]
        after, last_entry = covers, time.monotonic()
        log.info("clustering resumed", extra={"up_to": covers.decode(), "rows": replayed})

    # A resumed job whose runner logs were already complete goes straight to finishing.
    logs_done = time.monotonic()
    if not ended:
        rows = events = 0
        clustering_seconds = 0.0
        last_progress = time.monotonic()
        for updates, chunk in enumerate(chunks(r, run_id, after, last_entry), start=1):
            rows += len(chunk.rows)
            events += len(chunk.events)
            # A streamed run clusters as it goes, so it moves from running straight to analysing.
            if chunk.ended:
                logs_done = time.monotonic()
                log.info("runner logs complete", extra={"rows": rows, "events": events})
            tick = time.monotonic()
            update = cs.cluster(chunk.rows, chunk.events)
            clustering_seconds += time.monotonic() - tick
            if not write(r, run_id, {COVERS: chunk.last_id, UPDATE: update.model_dump_json()}):
                return
            if time.monotonic() - last_progress >= PROGRESS_LOG_SECONDS:
                last_progress = time.monotonic()
                log.info(
                    "clustering progress",
                    extra={
                        "rows": rows,
                        "events": events,
                        "updates": updates,
                        "clustering_seconds": round(clustering_seconds, 1),
                        "backlog": chunk.full,
                    },
                )
            # At most one cluster() per tick: tiny updates each re-send drifting percentiles and weights, bloating clustered and every SSE replay
            # A full read means a backlog, and sleeping would cap catching up at READ_COUNT rows per tick
            if not (chunk.ended or chunk.full):
                time.sleep(max(0.0, tick + UPDATE_INTERVAL_SECONDS - time.monotonic()))

    finish(r, run_id, lambda on_analysing: cs.finish(on_analysing=on_analysing), logs_done)


def run_batch(r: redis.Redis, run_id: str, config: Config) -> None:
    rows: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for chunk in chunks(r, run_id, b"0-0", None):
        rows += chunk.rows
        events += chunk.events
    logs_done = time.monotonic()
    log.info("runner logs complete", extra={"rows": len(rows), "events": len(events)})
    write(r, run_id, {STATUS: CLUSTERING})
    finish(r, run_id, lambda on_analysing: cluster_run(rows, events, config, on_analysing=on_analysing), logs_done)
