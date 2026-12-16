import json
import logging
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import redis
from archipelago import ClusteringError, ClusterStream, Config, cluster_run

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

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s %(message)s"
UPDATE_INTERVAL_SECONDS = 1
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
        log.info("run %s: its streams are already gone, so nothing was written", run_id)
        return False
    return True


def write_error(r: redis.Redis, run_id: str, phase: str, message: str) -> None:
    log.info("run %s failed in %s: %s", run_id, phase, message)
    write(r, run_id, {PHASE: phase, ERROR: message})


# A spawned process starts without the worker's logging setup or Redis connection.
def run_child(url: str, run_id: str, stream: bool, config_json: bytes) -> None:
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format=LOG_FORMAT)
    run_job(redis.Redis.from_url(url, decode_responses=False, socket_timeout=30), run_id, stream, config_json)


def run_job(r: redis.Redis, run_id: str, stream: bool, config_json: bytes) -> None:
    config = Config.model_validate_json(config_json)
    if not r.exists(clustered_key(run_id)):
        log.info("run %s: already finished and cleaned up, nothing to do", run_id)
        return
    last = r.xrevrange(clustered_key(run_id), count=1)
    # a final or error entry means an earlier delivery already finished this job
    if last and (FINAL in last[0][1] or ERROR in last[0][1]):
        return
    try:
        if stream:
            run_streamed(r, run_id, config, last[0][1][COVERS] if last else None)
        else:
            run_batch(r, run_id, config)
    except RunnerFailed as e:
        write_error(r, run_id, "runner", str(e))
    except ClusteringError as e:
        write_error(r, run_id, "clustering", str(e))


def run_streamed(r: redis.Redis, run_id: str, config: Config, covers: bytes | None) -> None:
    cs = ClusterStream(config)
    after = b"0-0"
    ended = False
    last_entry: float | None = None
    if covers is not None:
        # crash recovery: rebuild the state from the logs already clustered, in pages of READ_COUNT, writing nothing
        start: str | bytes = "-"
        while True:
            page = r.xrange(runner_logs_key(run_id), start, covers, count=READ_COUNT)
            chunk = split(page)
            cs.cluster(chunk.rows, chunk.events)
            ended = ended or chunk.ended
            if len(page) < READ_COUNT:
                break
            start = b"(" + page[-1][0]
        after, last_entry = covers, time.monotonic()
        log.info("run %s: replayed up to %s", run_id, covers.decode())

    if not ended:
        for chunk in chunks(r, run_id, after, last_entry):
            if chunk.ended:
                write(r, run_id, {STATUS: CLUSTERING})
            tick = time.monotonic()
            update = cs.cluster(chunk.rows, chunk.events)
            if not write(r, run_id, {COVERS: chunk.last_id, UPDATE: update.model_dump_json()}):
                return
            # at most one cluster() per tick: tiny updates each re-send drifting percentiles and weights, bloating clustered and every SSE replay
            # a full read means a backlog, and sleeping would cap catching up at READ_COUNT rows per tick
            if not (chunk.ended or chunk.full):
                time.sleep(max(0.0, tick + UPDATE_INTERVAL_SECONDS - time.monotonic()))

    write(r, run_id, {FINAL: cs.finish(on_analysing=lambda: write(r, run_id, {STATUS: ANALYSING})).model_dump_json()})


def run_batch(r: redis.Redis, run_id: str, config: Config) -> None:
    rows: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    for chunk in chunks(r, run_id, b"0-0", None):
        rows += chunk.rows
        events += chunk.events
    write(r, run_id, {STATUS: CLUSTERING})
    write(r, run_id, {FINAL: cluster_run(rows, events, config, on_analysing=lambda: write(r, run_id, {STATUS: ANALYSING})).model_dump_json()})
