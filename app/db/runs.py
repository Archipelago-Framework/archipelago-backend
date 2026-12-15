from datetime import datetime
from typing import Any
from uuid import UUID

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from app.models.runs import FINISHED_STATUSES, PROGRESS_STATUSES, CreateRun, Phase, RunError, RunStatus, Status


def _to_run_status(row: dict[str, Any]) -> RunStatus:
    error = RunError(phase=row["error_phase"], message=row["error_message"]) if row["error_phase"] else None
    return RunStatus(
        run_id=row["run_id"],
        run_name=row["run_name"],
        status=row["status"],
        stream=row["stream"],
        preset=row["preset"],
        run_settings=row["run_settings"],
        clustering=row["clustering"],
        error=error,
        created_at=row["created_at"],
        updated_at=row["updated_at"],
        started_at=row["started_at"],
        finished_at=row["finished_at"],
    )


async def insert_run(pool: AsyncConnectionPool, run_id: str, user_id: UUID, body: CreateRun) -> RunStatus:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "INSERT INTO runs (run_id, user_id, run_name, stream, preset, run_settings, clustering) VALUES (%s, %s, %s, %s, %s, %s, %s) RETURNING *",
            (run_id, user_id, body.run_name, body.stream, body.preset, Jsonb(body.run_settings), Jsonb(body.clustering.model_dump(mode="json"))),
        )
        row = await cur.fetchone()
    assert row is not None
    return _to_run_status(row)


async def get_run(pool: AsyncConnectionPool, run_id: str) -> RunStatus | None:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM runs WHERE run_id = %s", (run_id,))
        row = await cur.fetchone()
    return _to_run_status(row) if row else None


async def get_owned_run(pool: AsyncConnectionPool, run_id: str, user_id: UUID) -> RunStatus | None:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM runs WHERE run_id = %s AND user_id = %s", (run_id, user_id))
        row = await cur.fetchone()
    return _to_run_status(row) if row else None


async def rename_run(pool: AsyncConnectionPool, run_id: str, user_id: UUID, run_name: str) -> RunStatus | None:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "UPDATE runs SET run_name = %s, "
            "updated_at = CASE WHEN run_name IS DISTINCT FROM %s THEN now() ELSE updated_at END "
            "WHERE run_id = %s AND user_id = %s RETURNING *",
            (run_name, run_name, run_id, user_id),
        )
        row = await cur.fetchone()
    return _to_run_status(row) if row else None


async def delete_run(pool: AsyncConnectionPool, run_id: str, user_id: UUID) -> bool:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "DELETE FROM runs WHERE run_id = %s AND user_id = %s AND status = ANY(%s) AND streams_expired",
            (run_id, user_id, FINISHED_STATUSES),
        )
    return cur.rowcount == 1


async def list_runs(
    pool: AsyncConnectionPool, user_id: UUID, limit: int, status: Status | None, preset: str | None, before: tuple[datetime, str] | None
) -> list[RunStatus]:
    conditions = ["user_id = %s"]
    values: list[Any] = [user_id]
    if status is not None:
        conditions.append("status = %s")
        values.append(status)
    if preset is not None:
        conditions.append("preset = %s")
        values.append(preset)
    if before is not None:
        conditions.append("(created_at, run_id) < (%s, %s)")
        values.extend(before)
    where = " WHERE " + " AND ".join(conditions)
    async with pool.connection() as conn:
        cur = await conn.execute(
            f"SELECT * FROM runs{where} ORDER BY created_at DESC, run_id DESC LIMIT %s",
            (*values, limit),
        )
        return [_to_run_status(row) for row in await cur.fetchall()]


async def advance_status(pool: AsyncConnectionPool, run_id: str, to: Status) -> None:
    # the forward path a run moves along; failed and cancelled are exits from it, not steps on it
    order: list[Status] = ["queued", "running", "clustering", "done"]
    earlier = order[: order.index(to)]
    # Any step after 'queued' means the run has started, even if it skips straight to clustering
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET status = %s, started_at = COALESCE(started_at, now()), "
            "finished_at = CASE WHEN %s THEN now() ELSE finished_at END, updated_at = now() "
            "WHERE run_id = %s AND status = ANY(%s)",
            (to, to == "done", run_id, earlier),
        )


async def set_failed(pool: AsyncConnectionPool, run_id: str, phase: Phase, message: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET status = 'failed', error_phase = %s, error_message = %s, finished_at = now(), updated_at = now() "
            "WHERE run_id = %s AND status = ANY(%s)",
            (phase, message, run_id, PROGRESS_STATUSES),
        )


async def set_cancelling(pool: AsyncConnectionPool, run_id: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET status = 'cancelling', updated_at = now() WHERE run_id = %s AND status = ANY(%s)",
            (run_id, PROGRESS_STATUSES),
        )


async def request_run_cancellation(pool: AsyncConnectionPool, run_id: str, user_id: UUID) -> RunStatus | None:
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET status = 'cancelling', updated_at = now() WHERE run_id = %s AND user_id = %s AND status = ANY(%s)",
            (run_id, user_id, PROGRESS_STATUSES),
        )
        cur = await conn.execute("SELECT * FROM runs WHERE run_id = %s AND user_id = %s", (run_id, user_id))
        row = await cur.fetchone()
    return _to_run_status(row) if row else None


async def save_result(pool: AsyncConnectionPool, run_id: str, body: bytes) -> None:
    async with pool.connection() as conn, conn.transaction():
        cur = await conn.execute(
            "UPDATE runs SET status = 'done', finished_at = now(), updated_at = now() WHERE run_id = %s AND status = ANY(%s)",
            (run_id, PROGRESS_STATUSES),
        )
        if cur.rowcount == 0:
            return
        await conn.execute("INSERT INTO results (run_id, body) VALUES (%s, %s)", (run_id, body))


async def finish_cleanup(pool: AsyncConnectionPool, run_id: str) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE runs SET status = CASE WHEN status = 'cancelling' THEN 'cancelled' ELSE status END, "
            "finished_at = CASE WHEN status = 'cancelling' THEN now() ELSE finished_at END, "
            "streams_expired = true, updated_at = now() WHERE run_id = %s",
            (run_id,),
        )


async def list_unexpired(pool: AsyncConnectionPool) -> list[str]:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT run_id FROM runs WHERE NOT streams_expired")
        return [row["run_id"] for row in await cur.fetchall()]


async def get_result_body(pool: AsyncConnectionPool, run_id: str) -> bytes | None:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT body FROM results WHERE run_id = %s", (run_id,))
        row = await cur.fetchone()
    return bytes(row["body"]) if row else None
