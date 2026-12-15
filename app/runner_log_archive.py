import asyncio
import gzip
import json
import logging
import math
import time

from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis

from app.db import queries
from app.redis_names import DATA, KIND, runner_logs_key

READ_COUNT = 2000
BLOCK_MS = 1000
RETRY_SECONDS = 5
MAX_RETRY_SECONDS = 60
FILL_SECONDS = 5

logger = logging.getLogger(__name__)

type Entry = tuple[bytes, dict[bytes, bytes]]


def _compress_entries(entries: list[Entry]) -> bytes:
    # Keep data as the original JSON text so the archive preserves it verbatim.
    lines = (
        json.dumps({"id": entry_id.decode(), "kind": fields[KIND].decode(), "data": fields[DATA].decode()}, ensure_ascii=False)
        for entry_id, fields in entries
    )
    return gzip.compress(("\n".join(lines) + "\n").encode(), compresslevel=6, mtime=0)


class RunLogArchive:
    def __init__(self, run_id: str, pool: AsyncConnectionPool, redis: Redis) -> None:
        self.run_id = run_id
        self.pool = pool
        self.redis = redis
        self.key = runner_logs_key(run_id)
        self.last_stream_id = "0-0"
        self.retry_seconds: float = RETRY_SECONDS

    async def caught_up(self) -> bool:
        tail = await self.redis.xrevrange(self.key, count=1)
        return not tail or tail[0][0].decode() == self.last_stream_id

    async def follow(self) -> None:
        while True:
            try:
                await self._archive_from_checkpoint()
            except Exception:
                logger.exception("log archiving failed", extra={"retry_in_seconds": self.retry_seconds})
                await asyncio.sleep(self.retry_seconds)
                self.retry_seconds = min(self.retry_seconds * 2, MAX_RETRY_SECONDS)

    async def _archive_from_checkpoint(self) -> None:
        chunk_number, self.last_stream_id = await queries.get_run_log_checkpoint(self.pool, self.run_id)
        while True:
            # The runner writes small batches, so gather up to FILL_SECONDS of them into one chunk.
            entries: list[Entry] = []
            deadline = math.inf
            while len(entries) < READ_COUNT:
                wait_ms = min(BLOCK_MS, (deadline - time.monotonic()) * 1000)
                if wait_ms <= 0:
                    break
                after = entries[-1][0] if entries else self.last_stream_id
                response = await self.redis.xread({self.key: after}, count=READ_COUNT - len(entries), block=max(1, int(wait_ms)))
                if response:
                    deadline = min(deadline, time.monotonic() + FILL_SECONDS)
                    entries.extend(response[0][1])
            last_stream_id = entries[-1][0].decode()
            body = await asyncio.to_thread(_compress_entries, entries)
            await queries.save_run_log_chunk(self.pool, self.run_id, chunk_number + 1, last_stream_id, body)
            chunk_number += 1
            self.last_stream_id = last_stream_id
            logger.debug(
                "runner logs archived",
                extra={"chunk": chunk_number, "entries": len(entries), "compressed_bytes": len(body), "last_stream_id": last_stream_id},
            )
            self.retry_seconds = RETRY_SECONDS
