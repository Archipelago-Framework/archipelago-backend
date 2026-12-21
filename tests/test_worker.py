import ctypes
import json
import os
import signal
import threading
import time
from typing import Any

import pytest
import redis
from archipelago import ClusterStream, Config, cluster_run

from app.worker import __main__ as worker_main
from app.worker import jobs
from tests.conftest import SYNTHETIC_RUN_ID, push_logs, without_elapsed

CONFIG = Config(lsh=True, birch=True, denstream=True, attractors={"min_stall_evaluations": 12})
CLUSTERED = f"run:{SYNTHETIC_RUN_ID}:clustered"
CLUSTERING = {b"status": b"clustering"}
ANALYSING = {b"status": b"analysing"}
URL = os.environ["ARCHIPELAGO_REDIS_URL"]


# the synthetic run is short, so let streamed runs go live early and produce real updates
@pytest.fixture(autouse=True)
def short_warm_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("archipelago.stream.WARMUP_ROWS", 50)


# the API creates the clustered stream with the run, and the worker never creates it
@pytest.fixture(autouse=True)
def clustered_stream(sync_redis: redis.Redis, clean_stores: None) -> None:
    sync_redis.xgroup_create(CLUSTERED, "created", id="$", mkstream=True)
    sync_redis.xgroup_destroy(CLUSTERED, "created")


def split_logs(entries: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    return [e["data"] for e in entries if e["kind"] == "row"], [e["data"] for e in entries if e["kind"] == "event"]


def stream_id(entry_id: bytes) -> tuple[int, int]:
    ms, seq = entry_id.split(b"-")
    return int(ms), int(seq)


def clustered(client: redis.Redis) -> list[dict[bytes, bytes]]:
    return [fields for _, fields in client.xrange(CLUSTERED)]


def entry(kind: str, data: dict[str, Any], entry_id: str) -> tuple[bytes, dict[bytes, bytes]]:
    return entry_id.encode(), {b"kind": kind.encode(), b"data": json.dumps(data).encode()}


def test_batch_job_result_equals_the_module(sync_redis: redis.Redis, log_entries: list[dict[str, Any]]) -> None:
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, False, CONFIG.model_dump_json().encode())

    [clustering, analysing, final] = clustered(sync_redis)
    assert (clustering, analysing) == (CLUSTERING, ANALYSING)
    result = without_elapsed(final[b"final"])
    attractors = result["analyses"]["attractors"]
    assert attractors["status"] == "ready"
    assert attractors["episodes"] and attractors["nodes"] and attractors["edges"]
    assert result == without_elapsed(cluster_run(*split_logs(log_entries), CONFIG).model_dump_json())


def test_streamed_backlog_matches_the_module_without_sleeping(
    sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(jobs, "READ_COUNT", 100)
    sleeps: list[float] = []
    monkeypatch.setattr(jobs.time, "sleep", sleeps.append)
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)
    reference = ClusterStream(CONFIG)
    reference.cluster(*split_logs(log_entries))

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, True, CONFIG.model_dump_json().encode())

    entries = clustered(sync_redis)
    assert len(entries) > 4 and sleeps == []
    # a streamed run has no clustering step: analysing comes once finish() has clustered the rest
    assert entries[-2] == ANALYSING and CLUSTERING not in entries
    assert all(b"update" in e and b"covers" in e for e in entries[:-2])
    assert without_elapsed(entries[-1][b"final"]) == without_elapsed(reference.finish().model_dump_json())


# A worker that crashed after its update covering entry N must, on re-claim, rebuild its state
# from the logs up to N without writing anything, then carry on and reach the same final result.
# Paged recovery must give the same result as one read, also when covers lands on a page boundary.
@pytest.mark.parametrize("covered_at", [225, 199])
def test_streamed_job_recovers_from_its_last_update(
    sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch, covered_at: int
) -> None:
    monkeypatch.setattr(jobs, "READ_COUNT", 100)
    # Redeliver a row from the replayed prefix in the unread part of the stream.
    resumed_logs = [*log_entries[:250], log_entries[10], *log_entries[250:]]
    ids = push_logs(sync_redis, SYNTHETIC_RUN_ID, resumed_logs)
    covered = ids[covered_at]
    sync_redis.xadd(CLUSTERED, {"covers": covered, "update": "{}"})
    reference = ClusterStream(CONFIG)
    reference.cluster(*split_logs(log_entries))

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, True, CONFIG.model_dump_json().encode())

    entries = clustered(sync_redis)
    assert entries[0] == {b"covers": covered, b"update": b"{}"}
    assert [e for e in entries if b"status" in e] == [ANALYSING]
    new_covers = [stream_id(e[b"covers"]) for e in entries[1:-1] if b"covers" in e]
    assert new_covers and new_covers[0] > stream_id(covered) and new_covers == sorted(set(new_covers))
    assert new_covers[-1] == stream_id(ids[-1])
    result = without_elapsed(entries[-1][b"final"])
    assert result == without_elapsed(reference.finish().model_dump_json())
    batch = without_elapsed(cluster_run(*split_logs(log_entries), CONFIG).model_dump_json())
    assert result["analyses"]["attractors"] == batch["analyses"]["attractors"]


# A worker that crashed during the analyses left the analysing status after its last update; the re-claim must look past it.
# Six statuses (crashing again and again) reach past the first page recovery reads back.
@pytest.mark.parametrize("statuses", [1, 6])
def test_streamed_job_recovers_after_the_analysing_status(sync_redis: redis.Redis, log_entries: list[dict[str, Any]], statuses: int) -> None:
    ids = push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)
    sync_redis.xadd(CLUSTERED, {"covers": ids[-1], "update": "{}"})
    for _ in range(statuses):
        sync_redis.xadd(CLUSTERED, ANALYSING)
    reference = ClusterStream(CONFIG)
    reference.cluster(*split_logs(log_entries))

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, True, CONFIG.model_dump_json().encode())

    entries = clustered(sync_redis)
    assert [e for e in entries if b"status" in e] == [ANALYSING] * (statuses + 1)
    assert not any(b"covers" in e for e in entries[1:])
    assert without_elapsed(entries[-1][b"final"]) == without_elapsed(reference.finish().model_dump_json())


def test_backlog_longer_than_one_read_is_processed_fully_and_in_order(
    sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(jobs, "READ_COUNT", 100)
    ids = push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)

    read = list(jobs.chunks(sync_redis, SYNTHETIC_RUN_ID, b"0-0", None))

    rows, events = split_logs(log_entries)
    assert [c.full for c in read] == [True] * (len(ids) // 100) + [False] * (len(read) - len(ids) // 100)
    assert [row for c in read for row in c.rows] == rows
    assert [event for c in read for event in c.events] == events
    assert read[-1].ended and read[-1].last_id == ids[-1]


def test_finished_job_is_not_redone(sync_redis: redis.Redis, log_entries: list[dict[str, Any]]) -> None:
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)
    sync_redis.xadd(CLUSTERED, {"phase": "runner", "error": "island 3 crashed"})

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, True, CONFIG.model_dump_json().encode())

    assert len(clustered(sync_redis)) == 1


@pytest.mark.parametrize(
    ("terminator", "failure", "ended"),
    [
        (entry("abort", {"error": "runner unreachable"}, "3-0"), "runner unreachable", False),
        (entry("event", {"type": "run_end", "termination_reason": "error", "error": "island 3 crashed"}, "3-0"), "island 3 crashed", False),
        (
            entry("event", {"type": "run_end", "termination_reason": "error"}, "3-0"),
            "Runner reported the run as failed without an error message.",
            False,
        ),
        (
            entry("event", {"type": "run_end", "termination_reason": "time_limit", "error": "time limit of 3600 s"}, "3-0"),
            "time limit of 3600 s",
            False,
        ),
        (entry("event", {"type": "run_end", "termination_reason": "aborted"}, "3-0"), "Run cancelled.", False),
        (entry("event", {"type": "run_end", "termination_reason": "completed"}, "3-0"), None, True),
    ],
)
def test_first_terminator_wins(terminator: tuple[bytes, dict[bytes, bytes]], failure: str | None, ended: bool) -> None:
    before = [entry("row", {"seq": 1}, "1-0"), entry("event", {"type": "generation_end"}, "2-0")]
    after = [entry("row", {"seq": 2}, "4-0"), entry("abort", {"error": "late"}, "5-0")]

    chunk = jobs.split([*before, terminator, *after])

    assert (chunk.failure, chunk.ended, chunk.last_id) == (failure, ended, b"3-0")
    assert len(chunk.rows) == 1


@pytest.mark.parametrize("stream", [True, False])
def test_job_reports_the_runners_failure(sync_redis: redis.Redis, log_entries: list[dict[str, Any]], stream: bool) -> None:
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries[:200])
    sync_redis.xadd(f"run:{SYNTHETIC_RUN_ID}:runner_logs", {"kind": "abort", "data": json.dumps({"error": "island 3 crashed"})})

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, stream, CONFIG.model_dump_json().encode())

    assert clustered(sync_redis)[-1] == {b"phase": b"runner", b"error": b"island 3 crashed"}


def test_job_fails_when_logs_stop(sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(jobs, "IDLE_TIMEOUT_SECONDS", 1)
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries[:200])

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, False, CONFIG.model_dump_json().encode())

    assert clustered(sync_redis) == [{b"phase": b"runner", b"error": b"The runner stopped sending updates, so the run was stopped."}]


def test_clustering_error_is_reported_not_raised(sync_redis: redis.Redis, log_entries: list[dict[str, Any]]) -> None:
    without_run_start = [e for e in log_entries if e["data"].get("type") != "run_start"]
    push_logs(sync_redis, SYNTHETIC_RUN_ID, without_run_start)

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, False, CONFIG.model_dump_json().encode())

    [clustering, error] = clustered(sync_redis)
    assert clustering == CLUSTERING and error[b"phase"] == b"clustering"


def test_stale_job_does_no_work(sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> None:
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)
    sync_redis.delete(CLUSTERED)
    monkeypatch.setattr(jobs, "cluster_run", lambda *args: pytest.fail("clustered a cleaned-up run"))

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, False, CONFIG.model_dump_json().encode())

    assert not sync_redis.exists(CLUSTERED)


# A write after the streams expired would recreate the clustered stream with no TTL, holding a result nothing reads.
def test_job_stops_without_recreating_expired_streams(
    sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    class Expiring(ClusterStream):
        def cluster(self, rows: list[dict[str, Any]], events: list[dict[str, Any]]) -> Any:
            sync_redis.delete(CLUSTERED)
            return super().cluster(rows, events)

        def finish(self) -> Any:
            pytest.fail("finished a cleaned-up run")

    monkeypatch.setattr(jobs, "ClusterStream", Expiring)
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)

    jobs.run_job(sync_redis, SYNTHETIC_RUN_ID, True, CONFIG.model_dump_json().encode())
    jobs.write_error(sync_redis, SYNTHETIC_RUN_ID, "runner", "Run cancelled.")

    assert not sync_redis.exists(CLUSTERED)


def enqueue(client: redis.Redis, stream: bool = False) -> bytes:
    client.xgroup_create("pending_runs", "workers", id="0", mkstream=True)
    return client.xadd("pending_runs", {"run_id": SYNTHETIC_RUN_ID, "stream": "true" if stream else "false", "config": CONFIG.model_dump_json()})


def start_worker(client: redis.Redis) -> threading.Thread:
    worker = threading.Thread(target=worker_main.process_next, args=(client, "w1", URL))
    worker.start()
    return worker


def wait_for(condition: Any) -> None:
    deadline = time.monotonic() + 30
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def abort(client: redis.Redis) -> None:
    client.xadd(f"run:{SYNTHETIC_RUN_ID}:runner_logs", {"kind": "abort", "data": json.dumps({"error": "Run cancelled."})})


# Stand-ins for jobs.run_child, at module level so a spawned child can import them.


def crash(*args: Any) -> None:
    os.kill(os.getpid(), signal.SIGKILL)


def hold_the_gil(url: str, *args: Any) -> None:
    redis.Redis.from_url(url).set("holding", 1)
    # libc sleep called through PyDLL keeps the GIL for its whole length
    ctypes.PyDLL(None).sleep(3)


def analyse_slowly(*args: Any) -> None:
    def finish(self: Any, on_analysing: Any) -> None:
        on_analysing()
        time.sleep(60)

    jobs.ClusterStream.finish = finish
    jobs.run_child(*args)


def finish_then_linger(url: str, *args: Any) -> None:
    redis.Redis.from_url(url).xadd(CLUSTERED, {"final": "{}"})
    time.sleep(60)


def test_finished_job_is_acked_and_deleted(sync_redis: redis.Redis, log_entries: list[dict[str, Any]]) -> None:
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)
    enqueue(sync_redis)

    worker_main.process_next(sync_redis, "w1", URL)

    assert b"final" in clustered(sync_redis)[-1]
    assert sync_redis.xlen("pending_runs") == 0
    assert sync_redis.xpending("pending_runs", "workers")["pending"] == 0


def test_job_that_crashed_stays_pending_and_is_reclaimed(
    sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch
) -> None:
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)
    enqueue(sync_redis)
    monkeypatch.setattr(worker_main, "CLAIM_IDLE_MS", 0)
    monkeypatch.setattr(worker_main, "run_child", crash)

    with pytest.raises(RuntimeError, match="exited with code -9"):
        worker_main.process_next(sync_redis, "w1", URL)

    assert sync_redis.xlen("pending_runs") == 1
    assert sync_redis.xpending("pending_runs", "workers")["pending"] == 1

    monkeypatch.setattr(worker_main, "run_child", jobs.run_child)
    worker_main.process_next(sync_redis, "w2", URL)

    assert b"final" in clustered(sync_redis)[-1]
    assert sync_redis.xlen("pending_runs") == 0


# A job that kills its worker every time, e.g. out of memory, must not be re-claimed forever.
def test_job_over_the_delivery_limit_gives_up(sync_redis: redis.Redis, monkeypatch: pytest.MonkeyPatch) -> None:
    job_id = enqueue(sync_redis)
    sync_redis.xreadgroup("workers", "w1", {"pending_runs": ">"}, count=1)
    for _ in range(worker_main.MAX_DELIVERIES - 1):
        sync_redis.xclaim("pending_runs", "workers", "w1", 0, [job_id])
    monkeypatch.setattr(worker_main, "CLAIM_IDLE_MS", 0)
    monkeypatch.setattr(worker_main, "run_in_child", lambda *args: pytest.fail("ran a job over the limit"))

    worker_main.process_next(sync_redis, "w2", URL)

    assert clustered(sync_redis) == [{b"phase": b"internal", b"error": b"The run kept failing on the workers, so it was stopped."}]
    assert sync_redis.xlen("pending_runs") == 0
    assert sync_redis.xpending("pending_runs", "workers")["pending"] == 0


# The heartbeat comes from the worker, not the job's process, so a job that holds its GIL past the claim timeout still looks alive.
# The beat must also not count as a delivery, or a crashed job would look like it had already failed 3 times.
def test_job_holding_the_gil_is_not_claimed_by_another_worker(sync_redis: redis.Redis, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_main, "CLAIM_IDLE_MS", 500)
    monkeypatch.setattr(worker_main, "HEARTBEAT_SECONDS", 0.1)
    monkeypatch.setattr(worker_main, "ABORT_POLL_SECONDS", 0.05)
    monkeypatch.setattr(worker_main, "run_child", hold_the_gil)
    enqueue(sync_redis)
    other = redis.Redis.from_url(URL)

    worker = start_worker(sync_redis)
    wait_for(lambda: other.exists("holding"))
    time.sleep(1.5)
    stolen = other.xautoclaim("pending_runs", "workers", "w2", 500, "0-0", count=1)[1]
    [pending] = other.xpending_range("pending_runs", "workers", "-", "+", 10)
    worker.join()

    assert stolen == []
    assert pending["consumer"] == b"w1" and pending["times_delivered"] == 1
    assert sync_redis.xlen("pending_runs") == 0


def test_abort_stops_a_job_inside_finish(sync_redis: redis.Redis, log_entries: list[dict[str, Any]], monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_main, "ABORT_POLL_SECONDS", 0.05)
    monkeypatch.setattr(worker_main, "run_child", analyse_slowly)
    push_logs(sync_redis, SYNTHETIC_RUN_ID, log_entries)
    enqueue(sync_redis, stream=True)

    worker = start_worker(sync_redis)
    wait_for(lambda: ANALYSING in clustered(sync_redis))
    abort(sync_redis)
    cancelled_at = time.monotonic()
    worker.join(10)

    assert not worker.is_alive() and time.monotonic() - cancelled_at < 2
    entries = clustered(sync_redis)
    assert entries[-2:] == [ANALYSING, {b"phase": b"runner", b"error": b"Run cancelled."}]
    assert not any(b"final" in e for e in entries)
    assert sync_redis.xlen("pending_runs") == 0


# A cancel that lands after the job wrote its final, but before its process ended, must not add an error after it.
def test_abort_after_the_final_adds_nothing(sync_redis: redis.Redis, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker_main, "ABORT_POLL_SECONDS", 0.05)
    monkeypatch.setattr(worker_main, "run_child", finish_then_linger)
    enqueue(sync_redis)

    worker = start_worker(sync_redis)
    wait_for(lambda: clustered(sync_redis))
    abort(sync_redis)
    worker.join(10)

    assert not worker.is_alive()
    assert clustered(sync_redis) == [{b"final": b"{}"}]
    assert sync_redis.xlen("pending_runs") == 0
