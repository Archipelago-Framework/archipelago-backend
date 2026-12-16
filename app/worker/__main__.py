import json
import logging
import multiprocessing
import os
import signal
import socket
import sys
import time

import redis

from app import logs
from app.logs import setup_logging
from app.redis_names import ABORT, DATA, ERROR, FINAL, GROUP, JOB_CONFIG, JOB_RUN_ID, JOB_STREAM, KIND, PENDING_RUNS, clustered_key, runner_logs_key
from app.worker.jobs import run_child, write_error

CLAIM_IDLE_MS = 60000
HEARTBEAT_SECONDS = 15
ABORT_POLL_SECONDS = 1
MAX_DELIVERIES = 3
ERROR_BACKOFF_SECONDS = 5

log = logging.getLogger("app.worker")


def abort_message(r: redis.Redis, run_id: str) -> str | None:
    last = r.xrevrange(runner_logs_key(run_id), count=1)
    if last and last[0][1][KIND] == ABORT:
        return json.loads(last[0][1][DATA])["error"]
    return None


def run_in_child(r: redis.Redis, url: str, name: str, job_id: bytes, run_id: str, stream: bool, config_json: bytes) -> None:
    # spawn, not fork: a forked child would share this process's Redis connection
    child = multiprocessing.get_context("spawn").Process(target=run_child, args=(url, name, run_id, stream, config_json), daemon=True)
    child.start()
    log.info("job started", extra={"pid": child.pid})
    try:
        last_beat = time.monotonic()
        while True:
            child.join(ABORT_POLL_SECONDS)
            if child.exitcode is not None:
                break
            try:
                if time.monotonic() - last_beat >= HEARTBEAT_SECONDS:
                    # JUSTID: a plain XCLAIM would add 1 to the delivery count on every beat
                    r.xclaim(PENDING_RUNS, GROUP, name, 0, [job_id], justid=True)
                    last_beat = time.monotonic()
                message = abort_message(r, run_id)
            except redis.RedisError:
                log.exception("heartbeat failed")
                continue
            if message is not None:
                child.kill()
                child.join()
                log.info("job aborted", extra={"reason": message})
                last = r.xrevrange(clustered_key(run_id), count=1)
                # the job may have written its final or error just before it was stopped
                if not (last and (FINAL in last[0][1] or ERROR in last[0][1])):
                    write_error(r, run_id, "runner", message)
                return
    finally:
        if child.is_alive():
            child.kill()
            child.join()
    if child.exitcode != 0:
        raise RuntimeError(f"run {run_id}: job process exited with code {child.exitcode}")


# Takes one abandoned or new job, if there is one, and runs it to the end.
def process_next(r: redis.Redis, name: str, url: str) -> None:
    claimed = r.xautoclaim(PENDING_RUNS, GROUP, name, CLAIM_IDLE_MS, "0-0", count=1)[1]
    reclaimed = bool(claimed)
    if not claimed:
        read = r.xreadgroup(GROUP, name, {PENDING_RUNS: ">"}, count=1, block=5000)  # ms
        claimed = read[0][1] if read else []
    if not claimed:
        return
    job_id, fields = claimed[0]
    run_id = fields[JOB_RUN_ID].decode()
    token = logs.run_id.set(run_id)
    try:
        # XAUTOCLAIM counts as a delivery, so a job re-claimed once is at 2
        deliveries = r.xpending_range(PENDING_RUNS, GROUP, job_id, job_id, 1)[0]["times_delivered"]
        start = time.monotonic()
        if deliveries > MAX_DELIVERIES:
            log.error("job dropped", extra={"deliveries": deliveries, "max_deliveries": MAX_DELIVERIES})
            write_error(r, run_id, "internal", "The run kept failing on the workers, so it was stopped.")
        else:
            log.info(
                "job claimed",
                extra={"job_id": job_id.decode(), "delivery": deliveries, "reclaimed": reclaimed, "stream": fields[JOB_STREAM] == b"true"},
            )
            run_in_child(r, url, name, job_id, run_id, fields[JOB_STREAM] == b"true", fields[JOB_CONFIG])
        # Ack last: until then a crash leaves the job pending for another worker to claim
        r.xack(PENDING_RUNS, GROUP, job_id)
        r.xdel(PENDING_RUNS, job_id)
        log.info("job finished", extra={"duration_seconds": round(time.monotonic() - start, 1)})
    except (SystemExit, KeyboardInterrupt):
        log.info("job interrupted", extra={"reason": "worker stopping; the job stays pending for another worker"})
        raise
    finally:
        logs.run_id.reset(token)


def main() -> None:
    url = os.environ.get("ARCHIPELAGO_REDIS_URL")
    if url is None:
        sys.exit("missing required environment variable ARCHIPELAGO_REDIS_URL")
    name = os.environ.get("ARCHIPELAGO_WORKER_NAME", f"{socket.gethostname()}-{os.getpid()}")
    setup_logging("worker", worker=name)
    # redis-py 8 defaults to a 5 s socket timeout, which would cut the 5 s blocking read
    r = redis.Redis.from_url(url, decode_responses=False, socket_timeout=30)
    try:
        r.xgroup_create(PENDING_RUNS, GROUP, id="0", mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
    log.info("worker started", extra={"pid": os.getpid()})

    # Docker and systemd stop a worker with SIGTERM; raising unwinds the loop so the stop is logged and a running job is killed.
    def stop(_signum: int, _frame: object) -> None:
        raise SystemExit(0)

    signal.signal(signal.SIGTERM, stop)
    try:
        while True:
            try:
                process_next(r, name, url)
            except Exception:
                log.exception("worker error", extra={"reason": "a held job stays pending for another worker"})
                time.sleep(ERROR_BACKOFF_SECONDS)
    finally:
        log.info("worker stopping")


if __name__ == "__main__":
    main()
