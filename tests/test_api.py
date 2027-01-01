import asyncio
import base64
import gzip
import json
import os
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import anyio
import httpx
import psycopg
import pytest
import redis
from archipelago import Attractors, Config, Result
from psycopg_pool import AsyncConnectionPool

from app import runner as runner_client
from app.db import runs
from app.main import app
from app.models.runs import CreateRun, RunStatus, Status
from app.redis_names import FINAL, clustered_key
from app.routes import events as events_route
from app.worker import __main__ as worker_main
from tests.conftest import TEST_USER_ID, FakeRunner, parse_sse, push_logs

pytestmark = pytest.mark.anyio

BODY: dict[str, Any] = {
    "run_name": "baseline",
    "preset": "de-rastrigin",
    "run_settings": {"num_islands": 4, "evaluation_budget": 10000, "migration.enabled": True},
    "stream": True,
    "clustering": {"lsh": True},
}
RUN_ID = "run-20261027T000000Z-0123abcd"


async def seed_run(status: str = "queued", stream: bool = True) -> None:
    await runs.insert_run(app.state.pool, RUN_ID, TEST_USER_ID, CreateRun.model_validate({**BODY, "stream": stream}))
    if status == "failed":
        await runs.set_failed(app.state.pool, RUN_ID, "clustering", "boom")
    elif status in ("cancelling", "cancelled"):
        await runs.set_cancelling(app.state.pool, RUN_ID)
        if status == "cancelled":
            await runs.finish_cleanup(app.state.pool, RUN_ID)
    elif status != "queued":
        await runs.advance_status(app.state.pool, RUN_ID, status)


async def test_create_run_enqueues_the_job_before_starting_the_runner(api: httpx.AsyncClient, runner: FakeRunner, sync_redis: redis.Redis) -> None:
    jobs_at_start: list[int] = []
    streams_at_start: list[tuple[int, int]] = []

    def at_start() -> None:
        jobs_at_start.append(sync_redis.xlen("pending_runs"))
        for key in (f"run:{runner.started['run_id']}:runner_logs", f"run:{runner.started['run_id']}:clustered"):
            streams_at_start.append((sync_redis.xlen(key), len(sync_redis.xinfo_groups(key))))

    runner.on_start = at_start

    r = await api.post("/runs", json=BODY)

    assert r.status_code == 202
    run = r.json()
    assert run["status"] == "running"
    assert run["clustering"] == Config(lsh=True).model_dump(mode="json")
    assert jobs_at_start == [1]
    # The runner and the worker write with NOMKSTREAM, so their streams must already exist, empty and without the helper group.
    assert streams_at_start == [(0, 0), (0, 0)]
    [(_, job)] = sync_redis.xrange("pending_runs")
    assert job[b"run_id"].decode() == run["run_id"]
    assert job[b"stream"] == b"true"
    assert Config.model_validate_json(job[b"config"]) == Config(lsh=True)


async def test_create_run_stores_the_trimmed_run_name(api: httpx.AsyncClient) -> None:
    r = await api.post("/runs", json={**BODY, "run_name": "  baseline  "})

    assert r.status_code == 202
    assert r.json()["run_name"] == "baseline"
    run = await runs.get_run(app.state.pool, r.json()["run_id"])
    assert run is not None and run.run_name == "baseline"


async def test_create_run_stores_the_settings_it_sends_to_the_runner(api: httpx.AsyncClient, runner: FakeRunner) -> None:
    r = await api.post("/runs", json=BODY)

    assert r.status_code == 202
    run = r.json()
    assert run["run_settings"] == BODY["run_settings"]
    assert (await api.get(f"/runs/{run['run_id']}")).json()["run_settings"] == BODY["run_settings"]
    assert runner.started == {"run_id": run["run_id"], "preset": BODY["preset"], "overrides": BODY["run_settings"]}


async def test_rename_completed_run_preserves_settings_and_result(api: httpx.AsyncClient) -> None:
    await seed_run("running")
    stored_result = gzip.compress(b'{"graph": {}}')
    await runs.save_result(app.state.pool, RUN_ID, stored_result)
    path = f"/runs/{RUN_ID}"
    before = (await api.get(path)).json()

    response = await api.patch(path, json={"run_name": "  Renamed baseline  "})

    assert response.status_code == 200
    renamed = response.json()
    assert renamed == {**before, "run_name": "Renamed baseline", "updated_at": renamed["updated_at"]}
    assert datetime.fromisoformat(renamed["updated_at"]) > datetime.fromisoformat(before["updated_at"])
    assert (await api.patch(path, json={"run_name": "Renamed baseline"})).json() == renamed
    assert (await api.get(path)).json() == renamed
    assert (await api.get("/runs")).json()["runs"] == [renamed]
    assert await runs.get_result_body(app.state.pool, RUN_ID) == stored_result


async def test_rename_run_rejects_changes_to_other_fields(api: httpx.AsyncClient) -> None:
    await seed_run()
    response = await api.patch(f"/runs/{RUN_ID}", json={"run_name": "Renamed baseline", "status": "done"})

    assert response.status_code == 422


@pytest.mark.parametrize("name", ["", "   ", "x" * 101, "bad\x00name"])
async def test_rename_run_rejects_invalid_names_and_keeps_the_old_one(api: httpx.AsyncClient, name: str) -> None:
    await seed_run()
    path = f"/runs/{RUN_ID}"

    response = await api.patch(path, json={"run_name": name})

    assert response.status_code == 422
    assert (await api.get(path)).json()["run_name"] == BODY["run_name"]


@pytest.mark.parametrize("run_id", [RUN_ID, "not-a-run-id"])
async def test_rename_and_delete_of_a_missing_run_return_not_found(api: httpx.AsyncClient, run_id: str) -> None:
    assert (await api.patch(f"/runs/{run_id}", json={"run_name": "renamed"})).status_code == 404
    assert (await api.delete(f"/runs/{run_id}")).status_code == 404


@pytest.mark.parametrize(
    ("status", "detail"),
    [
        ("queued", "Cancel the run before deleting it."),
        ("running", "Cancel the run before deleting it."),
        ("clustering", "Cancel the run before deleting it."),
        ("cancelling", "This run is still cancelling. Try again in a moment."),
        ("failed", "This run is still being cleaned up. Try again in a moment."),
    ],
)
async def test_delete_refuses_a_run_until_it_is_finished_and_cleaned_up(api: httpx.AsyncClient, runner: FakeRunner, status: str, detail: str) -> None:
    await seed_run(status)
    path = f"/runs/{RUN_ID}"

    response = await api.delete(path)

    assert response.status_code == 409
    assert response.json()["detail"] == detail
    assert (await api.get(path)).json()["status"] == status
    assert runner.calls == []


async def test_delete_finished_run_waits_for_cleanup_and_removes_result(api: httpx.AsyncClient) -> None:
    await seed_run("running")
    await runs.save_result(app.state.pool, RUN_ID, gzip.compress(b'{"graph": {}}'))
    path = f"/runs/{RUN_ID}"

    response = await api.delete(path)
    assert response.status_code == 409
    assert (await api.get(f"{path}/result")).status_code == 200

    await runs.finish_cleanup(app.state.pool, RUN_ID)
    response = await api.delete(path)

    assert response.status_code == 204 and response.content == b""
    assert (await api.get(path)).status_code == 404
    assert (await api.get("/runs")).json()["runs"] == []
    assert await runs.get_result_body(app.state.pool, RUN_ID) is None
    assert (await api.delete(path)).status_code == 404


async def test_run_history_cursor_handles_tied_timestamps_and_new_runs(api: httpx.AsyncClient) -> None:
    ids = [f"run-20261027T000000Z-{value:08x}" for value in range(1, 42)]
    for run_id in ids:
        await runs.insert_run(app.state.pool, run_id, TEST_USER_ID, CreateRun.model_validate(BODY))
    async with app.state.pool.connection() as conn:
        await conn.execute("UPDATE runs SET created_at = '2026-10-27T00:00:00Z'")
    expected = ids[::-1]

    first = await api.get("/runs")
    assert first.status_code == 200
    assert [run["run_id"] for run in first.json()["runs"]] == expected[:20]
    assert (await api.get("/runs", params={"limit": 1})).json() == first.json()
    cursor = first.json()["next_cursor"]
    assert (await api.get("/runs", params={"cursor": cursor + "!!!!"})).status_code == 422
    await runs.insert_run(app.state.pool, "run-20261027T000000Z-0000002a", TEST_USER_ID, CreateRun.model_validate(BODY))

    second = await api.get("/runs", params={"cursor": cursor})
    assert [run["run_id"] for run in second.json()["runs"]] == expected[20:40]
    third = await api.get("/runs", params={"cursor": second.json()["next_cursor"]})
    assert [run["run_id"] for run in third.json()["runs"]] == expected[40:]
    assert third.json()["next_cursor"] is None


async def test_run_history_filters_metadata_and_empty_page(api: httpx.AsyncClient, runner: FakeRunner) -> None:
    await seed_run("failed")
    await runs.insert_run(app.state.pool, "run-20261027T000000Z-00000001", TEST_USER_ID, CreateRun.model_validate({**BODY, "preset": "other"}))
    await runs.insert_run(app.state.pool, "run-20261027T000000Z-00000002", TEST_USER_ID, CreateRun.model_validate(BODY))
    await runs.advance_status(app.state.pool, "run-20261027T000000Z-00000002", "running")
    response = await api.get("/runs", params={"status": "failed", "preset": "de-rastrigin"})
    assert response.status_code == 200
    [run] = response.json()["runs"]
    assert run["run_id"] == RUN_ID and run["status"] == "failed"
    assert run["run_name"] == BODY["run_name"]
    assert run["preset"] == BODY["preset"] and run["run_settings"] == BODY["run_settings"]
    assert run["stream"] is True and run["clustering"] == Config(lsh=True).model_dump(mode="json")
    assert run["error"] == {"phase": "clustering", "message": "boom"}
    assert runner.calls == []
    empty = await api.get("/runs", params={"preset": "removed-preset"})
    assert empty.json() == {"runs": [], "next_cursor": None}


def cursor(value: object) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).decode()


@pytest.mark.parametrize(
    "params",
    [
        {"cursor": "not base64!"},
        {"cursor": cursor(["2026-10-27T00:00:00+00:00", RUN_ID])},
        {"cursor": cursor({"created_at": "2026-10-27T00:00:00+00:00"})},
        {"cursor": cursor({"created_at": "2026-10-27T00:00:00", "run_id": RUN_ID})},
        {"cursor": cursor({"created_at": "2026-10-27T00:00:00+05:30", "run_id": RUN_ID})},
        {"cursor": cursor({"created_at": "2026-10-27T00:00:00+00:00", "run_id": "run-1"})},
    ],
)
async def test_malformed_history_cursors_are_422(api: httpx.AsyncClient, params: dict[str, str]) -> None:
    r = await api.get("/runs", params=params)

    assert r.status_code == 422 and r.json() == {"detail": "This page link is invalid."}


async def test_unknown_history_status_is_422(api: httpx.AsyncClient) -> None:
    assert (await api.get("/runs", params={"status": "finished"})).status_code == 422


# Users' runs and results must never sit in a browser's disk cache, where they stay readable after logout.
async def test_every_kind_of_response_is_marked_no_store(api: httpx.AsyncClient) -> None:
    await seed_run()
    await runs.save_result(app.state.pool, RUN_ID, gzip.compress(b"{}"))

    responses = [
        await api.get("/runs"),
        await api.get(f"/runs/{RUN_ID}/result"),
        await api.get(f"/runs/{RUN_ID}/events"),
        await api.get("/runs/not-a-run"),
        await api.get("/runs", headers={"Cookie": ""}),
        await api.get("/health"),
    ]

    assert [r.status_code for r in responses] == [200, 200, 200, 404, 401, 200]
    assert all(r.headers["cache-control"] == "no-store" for r in responses)


async def test_run_lookup_returns_the_same_metadata_as_history(api: httpx.AsyncClient, runner: FakeRunner) -> None:
    await seed_run("failed")

    response = await api.get(f"/runs/{RUN_ID}")

    assert response.status_code == 200
    assert response.json() == (await api.get("/runs")).json()["runs"][0]
    assert runner.calls == []


# What a Redis restart does to the API's idle connections.
async def test_create_run_survives_a_dead_pooled_redis_connection(api: httpx.AsyncClient, sync_redis: redis.Redis) -> None:
    assert (await api.get("/health")).status_code == 200
    assert sync_redis.client_kill_filter(_type="normal", skipme=True) >= 1

    r = await api.post("/runs", json=BODY)

    assert r.status_code == 202
    assert sync_redis.xlen("pending_runs") == 1


async def test_runner_rejection_fails_the_run_and_aborts_the_job(api: httpx.AsyncClient, runner: FakeRunner, sync_redis: redis.Redis) -> None:
    runner.start = httpx.Response(422, json={"error": "unknown preset 'de-rastrigin'"})

    r = await api.post("/runs", json=BODY)

    assert r.status_code == 422
    assert r.json() == {"detail": "unknown preset 'de-rastrigin'"}
    [(_, job)] = sync_redis.xrange("pending_runs")
    run_id = job[b"run_id"].decode()
    run = await runs.get_run(app.state.pool, run_id)
    assert run is not None and run.status == "failed"
    assert run.error is not None and (run.error.phase, run.error.message) == ("runner", "unknown preset 'de-rastrigin'")
    [(_, abort)] = sync_redis.xrange(f"run:{run_id}:runner_logs")
    assert abort[b"kind"] == b"abort"
    assert json.loads(abort[b"data"]) == {"error": "unknown preset 'de-rastrigin'"}


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (httpx.ConnectError("connection refused"), "Couldn't reach the runner"),
        (httpx.ReadTimeout("timed out"), "The runner timed out."),
        (httpx.Response(503, json={"error": "runner is shutting down"}), "The runner couldn't start the run."),
    ],
)
async def test_failed_start_gives_502_and_fails_the_run(
    api: httpx.AsyncClient, runner: FakeRunner, sync_redis: redis.Redis, answer: httpx.Response | Exception, message: str
) -> None:
    runner.start = answer

    r = await api.post("/runs", json=BODY)

    assert r.status_code == 502
    [(_, job)] = sync_redis.xrange("pending_runs")
    run = await runs.get_run(app.state.pool, job[b"run_id"].decode())
    assert run is not None and run.status == "failed" and run.error is not None and run.error.phase == "runner"
    assert run.error.message == r.json()["detail"] and message in run.error.message


@pytest.mark.parametrize(
    "body",
    [
        {**BODY, "clustering": {}},
        {**BODY, "clustering": {"lsh": True, "attractors": {"min_stall_evaluations": 0}}},
        {**BODY, "clustering": {"lsh": True, "attractors": {"coordinate_epsilon": -1}}},
        {**BODY, "unknown": 1},
        {key: value for key, value in BODY.items() if key != "run_name"},
        {**BODY, "run_name": "   "},
        {key: value for key, value in BODY.items() if key != "run_settings"},
    ],
)
async def test_invalid_body_is_rejected_before_anything_happens(
    api: httpx.AsyncClient, runner: FakeRunner, sync_redis: redis.Redis, body: dict[str, Any]
) -> None:
    r = await api.post("/runs", json=body)

    assert r.status_code == 422
    assert sync_redis.xlen("pending_runs") == 0
    assert runner.calls == []


async def test_presets_are_forwarded_byte_for_byte(api: httpx.AsyncClient, runner: FakeRunner) -> None:
    body = b'{"overrides": {"seed": {"type": "int"}}, "presets": [{"preset": "x"}]}'
    runner.presets = httpx.Response(200, content=body)

    r = await api.get("/presets")

    assert r.status_code == 200
    assert r.content == body


async def test_presets_give_502_when_the_runner_fails(api: httpx.AsyncClient, runner: FakeRunner) -> None:
    runner.presets = httpx.Response(500)

    assert (await api.get("/presets")).status_code == 502


@pytest.mark.parametrize(
    "path",
    ["/runs/not-a-run", f"/runs/{RUN_ID}", "/runs/not-a-run/result", f"/runs/{RUN_ID}/result", "/runs/not-a-run/events", f"/runs/{RUN_ID}/events"],
)
async def test_malformed_and_unknown_runs_are_404(api: httpx.AsyncClient, path: str) -> None:
    r = await api.get(path)

    assert r.status_code == 404
    assert r.json() == {"detail": "This run doesn't exist."}


@pytest.mark.parametrize("status", ["running", "failed", "cancelled"])
async def test_result_is_404_until_the_run_is_done(api: httpx.AsyncClient, status: str) -> None:
    await seed_run(status)

    r = await api.get(f"/runs/{RUN_ID}/result")

    assert r.status_code == 404
    assert r.json() == {"detail": "This run has no result yet."}


@pytest.mark.parametrize(("accept", "encoding"), [("gzip", "gzip"), ("identity", None)])
async def test_result_is_served_as_stored(api: httpx.AsyncClient, accept: str, encoding: str | None) -> None:
    final = b'{"graph": {"nodes": [1, 2, 3]}}'
    await seed_run()
    await runs.save_result(app.state.pool, RUN_ID, gzip.compress(final))

    r = await api.get(f"/runs/{RUN_ID}/result", headers={"Accept-Encoding": accept})

    assert r.status_code == 200
    assert r.headers.get("content-encoding") == encoding
    assert r.content == final


@pytest.mark.parametrize("stream", [False, True], ids=["batch", "streamed"])
async def test_attractors_reach_sse_and_the_stored_result(
    api: httpx.AsyncClient, runner: FakeRunner, sync_redis: redis.Redis, log_entries: list[dict[str, Any]], stream: bool
) -> None:
    clustering = {"lsh": True, "attractors": {"min_stall_evaluations": 12}}
    created = await api.post("/runs", json={**BODY, "stream": stream, "clustering": clustering})
    assert created.status_code == 202
    run_id = created.json()["run_id"]
    path = f"/runs/{run_id}"
    run_logs = [{**entry, "data": {**entry["data"], "run_id": run_id}} for entry in log_entries]
    push_logs(sync_redis, run_id, run_logs)
    runner.state = "finished"

    await asyncio.to_thread(worker_main.process_next, sync_redis, "worker-1", os.environ["ARCHIPELAGO_REDIS_URL"])

    [(final_id, fields)] = sync_redis.xrevrange(clustered_key(run_id), count=1)
    final = fields[FINAL]
    attractors = Result.model_validate_json(final).analyses.attractors
    assert isinstance(attractors, Attractors)
    assert attractors.settings.min_stall_evaluations == 12
    assert attractors.episodes and attractors.edges

    async with asyncio.timeout(10):
        events = await api.get(f"{path}/events")
        while (stored := await runs.get_result_body(app.state.pool, run_id)) is None:
            await asyncio.sleep(0.05)
    assert events.status_code == 200
    assert parse_sse(events.text)[-1] == ("final", final_id.decode(), json.loads(final))
    assert gzip.decompress(stored) == final
    result = await api.get(f"{path}/result", headers={"Accept-Encoding": "gzip"})
    assert result.status_code == 200
    assert result.headers["content-encoding"] == "gzip"
    assert result.content == final

    run = (await api.get(path)).json()
    assert run["status"] == "done" and run["error"] is None
    # A streamed run clusters as it goes, so it never enters the clustering status.
    assert (run["clustering_started_at"] is None) == stream
    keys = (
        ("search_started_at", "analysis_started_at", "run_ended_at")
        if stream
        else ("search_started_at", "clustering_started_at", "analysis_started_at", "run_ended_at")
    )
    steps = [datetime.fromisoformat(run[key]) for key in keys]
    assert steps == sorted(steps)


async def test_events_replay_the_clustered_stream_and_close_after_final(api: httpx.AsyncClient, sync_redis: redis.Redis) -> None:
    await seed_run()
    key = f"run:{RUN_ID}:clustered"
    first = sync_redis.xadd(key, {"covers": "1-0", "update": '{"n": 1}'}).decode()
    second = sync_redis.xadd(key, {"covers": "2-0", "update": '{"n": 2}'}).decode()
    final = sync_redis.xadd(key, {"final": '{"n": 3}'}).decode()

    events = parse_sse((await api.get(f"/runs/{RUN_ID}/events")).text)
    resumed = parse_sse((await api.get(f"/runs/{RUN_ID}/events", headers={"Last-Event-ID": first})).text)

    assert events == [("status", None, {"status": "queued"}), ("update", first, {"n": 1}), ("update", second, {"n": 2}), ("final", final, {"n": 3})]
    assert resumed == [("status", None, {"status": "queued"}), ("update", second, {"n": 2}), ("final", final, {"n": 3})]


async def test_events_end_with_the_error_of_a_failed_run(api: httpx.AsyncClient, sync_redis: redis.Redis) -> None:
    await seed_run()
    sync_redis.xadd(f"run:{RUN_ID}:clustered", {"phase": "clustering", "error": "bad genome"})

    events = parse_sse((await api.get(f"/runs/{RUN_ID}/events")).text)

    assert events[-1] == ("error", None, {"phase": "clustering", "message": "bad genome"})


async def test_events_give_the_error_not_a_final_for_a_run_that_already_failed(api: httpx.AsyncClient, sync_redis: redis.Redis) -> None:
    await seed_run("failed")
    sync_redis.xadd(f"run:{RUN_ID}:clustered", {"final": '{"n": 3}'})

    events = parse_sse((await api.get(f"/runs/{RUN_ID}/events")).text)

    assert events == [("status", None, {"status": "failed"}), ("error", None, {"phase": "clustering", "message": "boom"})]


async def test_events_forward_worker_statuses_and_never_move_back(api: httpx.AsyncClient, sync_redis: redis.Redis) -> None:
    await seed_run("running")
    key = f"run:{RUN_ID}:clustered"
    sync_redis.xadd(key, {"status": "clustering"})
    update = sync_redis.xadd(key, {"covers": "1-0", "update": '{"n": 1}'}).decode()
    sync_redis.xadd(key, {"status": "analysing"})
    sync_redis.xadd(key, {"status": "clustering"})
    final = sync_redis.xadd(key, {"final": '{"n": 2}'}).decode()

    events = parse_sse((await api.get(f"/runs/{RUN_ID}/events")).text)

    assert events == [
        ("status", None, {"status": "running"}),
        ("status", None, {"status": "clustering"}),
        ("update", update, {"n": 1}),
        ("status", None, {"status": "analysing"}),
        ("final", final, {"n": 2}),
    ]


async def test_events_read_the_run_once_per_pass(api: httpx.AsyncClient, sync_redis: redis.Redis, monkeypatch: pytest.MonkeyPatch) -> None:
    await seed_run()
    await runs.save_result(app.state.pool, RUN_ID, gzip.compress(b"{}"))
    sync_redis.xadd(f"run:{RUN_ID}:clustered", {"covers": "1-0", "update": '{"n": 1}'})
    monkeypatch.setattr(events_route, "SSE_BLOCK_MS", 50)
    calls = {"get_run": 0, "xread": 0}
    get_run, xread = runs.get_owned_run, app.state.redis.xread

    async def counted_get_run(*args: Any) -> Any:
        calls["get_run"] += 1
        return await get_run(*args)

    async def counted_xread(*args: Any, **kwargs: Any) -> Any:
        calls["xread"] += 1
        return await xread(*args, **kwargs)

    monkeypatch.setattr(runs, "get_owned_run", counted_get_run)
    monkeypatch.setattr(app.state.redis, "xread", counted_xread)

    events = parse_sse((await api.get(f"/runs/{RUN_ID}/events")).text)

    assert [event for event, _, _ in events] == ["status", "update"]
    # One read to open the stream, then one per pass.
    assert calls["get_run"] == calls["xread"] + 1


async def test_a_read_in_progress_finishes_when_the_stream_is_cancelled(monkeypatch: pytest.MonkeyPatch) -> None:
    finished = anyio.Event()

    async def slow_get_run(*args: Any) -> None:
        await anyio.sleep(0.2)
        finished.set()

    monkeypatch.setattr(runs, "get_owned_run", slow_get_run)
    async with anyio.create_task_group() as group:
        group.start_soon(events_route._read_run, None, RUN_ID, TEST_USER_ID)
        await anyio.sleep(0.05)
        group.cancel_scope.cancel()

    assert finished.is_set()


async def test_events_of_a_done_run_with_expired_streams_say_done(api: httpx.AsyncClient) -> None:
    await seed_run()
    await runs.save_result(app.state.pool, RUN_ID, gzip.compress(b"{}"))

    events = parse_sse((await api.get(f"/runs/{RUN_ID}/events")).text)

    assert events == [("status", None, {"status": "done"})]


@pytest.mark.parametrize("path", ["/runs/nope/cancel", "/runs/run-20261027T000000Z-00000000/cancel"])
async def test_cancel_of_a_malformed_or_unknown_run_is_404(api: httpx.AsyncClient, runner: FakeRunner, path: str) -> None:
    r = await api.post(path)

    assert r.status_code == 404
    assert r.json() == {"detail": "This run doesn't exist."}
    assert runner.calls == []


@pytest.mark.parametrize("status", ["done", "failed", "cancelled"])
async def test_cancel_of_a_final_run_is_a_no_op_without_the_runner(api: httpx.AsyncClient, runner: FakeRunner, status: str) -> None:
    await seed_run(status)

    r = await api.post(f"/runs/{RUN_ID}/cancel")

    assert r.status_code == 200
    assert r.json()["status"] == status
    assert runner.calls == []


@pytest.mark.parametrize("status", ["queued", "running", "clustering"])
async def test_cancel_records_the_request_without_waiting_for_the_runner(api: httpx.AsyncClient, runner: FakeRunner, status: str) -> None:
    await seed_run(status)
    runner.cancel = httpx.ConnectError("refused")

    response = await api.post(f"/runs/{RUN_ID}/cancel")
    repeated = await api.post(f"/runs/{RUN_ID}/cancel")

    assert response.status_code == repeated.status_code == 202
    assert response.json()["status"] == "cancelling" and response.json()["error"] is None
    assert repeated.json() == response.json()
    assert (await api.get(f"/runs/{RUN_ID}")).json()["status"] == "cancelling"
    assert (await api.get("/runs", params={"status": "cancelling"})).json()["runs"][0] == response.json()
    assert runner.calls == []


# A result saved before the cancellation request wins the state transition.
async def test_cancel_that_loses_to_the_result_returns_the_done_run(api: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch) -> None:
    await seed_run("running")
    cancel_owned_run = runs.cancel_owned_run

    async def result_saved_first(pool: AsyncConnectionPool, run_id: str, user_id: UUID) -> tuple[RunStatus, Status | None] | None:
        await runs.save_result(pool, run_id, b"result")
        return await cancel_owned_run(pool, run_id, user_id)

    monkeypatch.setattr(runs, "cancel_owned_run", result_saved_first)

    response = await api.post(f"/runs/{RUN_ID}/cancel")

    assert response.status_code == 200
    assert response.json()["status"] == "done"


async def test_events_of_a_cancelled_run_end_with_the_status_only(api: httpx.AsyncClient, sync_redis: redis.Redis) -> None:
    await seed_run("cancelled")
    sync_redis.xadd(f"run:{RUN_ID}:clustered", {"update": '{"n": 1}'})
    sync_redis.xadd(f"run:{RUN_ID}:clustered", {"phase": "runner", "error": "Run cancelled"})
    sync_redis.xadd(f"run:{RUN_ID}:clustered", {"final": '{"n": 3}'})

    events = parse_sse((await api.get(f"/runs/{RUN_ID}/events")).text)

    assert events == [("status", None, {"status": "cancelled"})]


async def test_events_wait_for_cancellation_and_ignore_late_worker_messages(
    api: httpx.AsyncClient, sync_redis: redis.Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    await seed_run("running")
    started, waiting = asyncio.Event(), asyncio.Event()
    xread = app.state.redis.xread
    last_id: str | None = None

    async def observe_reads(streams: dict[str, str], *args: Any, **kwargs: Any) -> Any:
        started.set()
        if streams.get(f"run:{RUN_ID}:clustered") == last_id:
            waiting.set()
        return await xread(streams, *args, **kwargs)

    monkeypatch.setattr(app.state.redis, "xread", observe_reads)
    response = asyncio.create_task(api.get(f"/runs/{RUN_ID}/events"))
    try:
        await asyncio.wait_for(started.wait(), 3)
        await runs.set_cancelling(app.state.pool, RUN_ID)
        for fields in ({"update": '{"n": 1}'}, {"phase": "runner", "error": "Run cancelled"}, {"final": '{"n": 3}'}):
            last_id = sync_redis.xadd(f"run:{RUN_ID}:clustered", fields).decode()
        await asyncio.wait_for(waiting.wait(), 3)
        assert not response.done()
        await runs.finish_cleanup(app.state.pool, RUN_ID)
        events = parse_sse((await asyncio.wait_for(response, 3)).text)
        assert events == [
            ("status", None, {"status": "running"}),
            ("status", None, {"status": "cancelling"}),
            ("status", None, {"status": "cancelled"}),
        ]
    finally:
        response.cancel()
        await asyncio.gather(response, return_exceptions=True)


async def test_statuses_only_move_forward(api: httpx.AsyncClient) -> None:
    await seed_run()
    await runs.set_failed(app.state.pool, RUN_ID, "runner", "island crashed")
    await runs.advance_status(app.state.pool, RUN_ID, "done")
    await runs.save_result(app.state.pool, RUN_ID, gzip.compress(b"{}"))

    run = await runs.get_run(app.state.pool, RUN_ID)
    assert run is not None and run.status == "failed"
    assert await runs.get_result_body(app.state.pool, RUN_ID) is None


async def test_records_when_a_run_starts_and_finishes(api: httpx.AsyncClient) -> None:
    await seed_run()
    queued = (await api.get(f"/runs/{RUN_ID}")).json()
    assert queued["search_started_at"] is None and queued["run_ended_at"] is None

    await runs.advance_status(app.state.pool, RUN_ID, "running")
    started = (await api.get(f"/runs/{RUN_ID}")).json()["search_started_at"]
    await runs.advance_status(app.state.pool, RUN_ID, "clustering", datetime(2026, 12, 14, 1, 0, tzinfo=UTC))
    await runs.advance_status(app.state.pool, RUN_ID, "analysing", datetime(2026, 12, 14, 1, 5, tzinfo=UTC))
    # a late or replayed step is ignored, keeping the first time each status was reached
    await runs.advance_status(app.state.pool, RUN_ID, "clustering", datetime(2026, 12, 14, 1, 9, tzinfo=UTC))
    analysing = (await api.get(f"/runs/{RUN_ID}")).json()
    assert started is not None and analysing["search_started_at"] == started and analysing["run_ended_at"] is None
    assert analysing["status"] == "analysing"
    assert datetime.fromisoformat(analysing["clustering_started_at"]) == datetime(2026, 12, 14, 1, 0, tzinfo=UTC)
    assert datetime.fromisoformat(analysing["analysis_started_at"]) == datetime(2026, 12, 14, 1, 5, tzinfo=UTC)

    await runs.save_result(app.state.pool, RUN_ID, gzip.compress(b"{}"))
    done = (await api.get(f"/runs/{RUN_ID}")).json()
    assert done["search_started_at"] == started and done["run_ended_at"] >= started


async def test_a_cancelled_run_finishes_when_it_stops_not_when_asked(api: httpx.AsyncClient) -> None:
    await seed_run("cancelling")
    cancelling = await runs.get_run(app.state.pool, RUN_ID)
    assert cancelling is not None and cancelling.run_ended_at is None

    await runs.finish_cleanup(app.state.pool, RUN_ID)
    run = await runs.get_run(app.state.pool, RUN_ID)
    assert run is not None and run.status == "cancelled" and run.run_ended_at is not None


async def test_health(api: httpx.AsyncClient) -> None:
    r = await api.get("/health")

    assert r.status_code == 200
    body = r.json()
    assert (body["status"], body["db"], body["redis"], body["runner"], body["ready"]) == ("ok", True, True, True, True)


@pytest.mark.parametrize(
    "response",
    [httpx.Response(503, json={"status": "unavailable"}), httpx.ConnectError("runner offline"), httpx.Response(200, text="not JSON")],
)
async def test_unhealthy_runner_does_not_make_the_backend_unavailable(
    api: httpx.AsyncClient, runner: FakeRunner, response: httpx.Response | Exception
) -> None:
    runner.health = response

    r = await api.get("/health")

    assert r.status_code == 200
    body = r.json()
    assert (body["status"], body["db"], body["redis"], body["runner"], body["ready"]) == ("ok", True, True, False, False)


@pytest.mark.parametrize("dependency", ["db", "redis"])
async def test_health_still_reports_unavailable_for_backend_dependency_failures(
    api: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch, dependency: str
) -> None:
    def broken_connection() -> None:
        raise psycopg.OperationalError("postgres offline")

    async def broken_ping() -> None:
        raise redis.RedisError("redis offline")

    if dependency == "db":
        monkeypatch.setattr(app.state.pool, "connection", broken_connection)
    else:
        monkeypatch.setattr(app.state.redis, "ping", broken_ping)

    r = await api.get("/health")

    assert r.status_code == 503
    body = r.json()
    assert body["status"] == "unavailable" and body["ready"] is False
    assert body["db"] is (dependency != "db") and body["redis"] is (dependency != "redis")
    assert body["runner"] is True


async def test_health_does_not_wait_indefinitely_for_the_runner(api: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch) -> None:
    async def stalled_health(client: httpx.AsyncClient) -> bool:
        await asyncio.Event().wait()
        return True

    monkeypatch.setattr(runner_client, "health", stalled_health)

    r = await asyncio.wait_for(api.get("/health"), timeout=3)

    assert r.status_code == 200
    assert r.json()["runner"] is False and r.json()["ready"] is False
