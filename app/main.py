import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from redis.asyncio import Redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import ResponseError

from app import __version__, runner
from app.db import queries
from app.logs import setup_logging
from app.redis_names import GROUP, PENDING_RUNS
from app.request_log import RequestLogMiddleware
from app.routes import router
from app.settings import load_settings
from app.supervisor import cancel_all, start_supervisor

REDIS_MAX_CONNECTIONS = 200

setup_logging("api")
logger = logging.getLogger("app")

settings = load_settings()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    pool = await queries.open_pool(settings.database_url)
    await queries.apply_schema(pool)
    # a pooled connection that died (e.g. Redis restarted) is reopened and the command retried once
    redis = Redis.from_url(settings.redis_url, decode_responses=False, max_connections=REDIS_MAX_CONNECTIONS, retry_on_error=[RedisConnectionError])
    try:
        await redis.xgroup_create(PENDING_RUNS, GROUP, id="0", mkstream=True)
    except ResponseError as e:
        if "BUSYGROUP" not in str(e):
            raise
    client = runner.make_client(settings.runner_url)
    app.state.pool = pool
    app.state.redis = redis
    app.state.runner = client

    unexpired = await queries.list_unexpired(pool)
    for run_id in unexpired:
        start_supervisor(run_id, pool, redis, client)
    logger.info("api started", extra={"version": __version__, "runner_url": settings.runner_url, "resumed_runs": len(unexpired)})

    yield

    logger.info("api stopping")

    await cancel_all()
    await client.aclose()
    await redis.aclose()
    await pool.close()


app = FastAPI(title="archipelago-backend", version=__version__, lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origins, allow_methods=["*"], allow_headers=["*"])
app.add_middleware(RequestLogMiddleware)
app.include_router(router)
