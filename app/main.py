import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles

from app.config import settings
from app.database import create_redis_client, engine, init_db
from app.errors import register_exception_handlers
from app.rate_limit import SlidingWindowRateLimitMiddleware
from app.routers import eval as eval_router
from app.routers import orders as orders_router
from app.routers import payments as payments_router
from app.routers import riders as riders_router
from app.routers import support as support_router
from app.routers import tracking as tracking_router

logger = logging.getLogger("tomato.api")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    await init_db()
    redis_client = create_redis_client()
    app.state.redis = redis_client

    worker_redis = None
    worker_stop_event: asyncio.Event | None = None
    worker_tasks: list[asyncio.Task[None]] = []
    if settings.run_embedded_worker:
        from app.worker import dispatch_loop, expiry_loop

        worker_redis = create_redis_client()
        worker_stop_event = asyncio.Event()
        worker_tasks = [
            asyncio.create_task(dispatch_loop(worker_redis, worker_stop_event)),
            asyncio.create_task(expiry_loop(worker_redis, worker_stop_event)),
        ]
        logger.info("Started embedded dispatch_loop and expiry_loop background tasks")

    try:
        yield
    finally:
        if worker_stop_event is not None:
            worker_stop_event.set()
        for task in worker_tasks:
            task.cancel()
        if worker_tasks:
            await asyncio.gather(*worker_tasks, return_exceptions=True)
            logger.info("Stopped embedded worker background tasks")
        if worker_redis is not None:
            await worker_redis.aclose()
        await redis_client.aclose()
        await engine.dispose()


app = FastAPI(
    title="Tomato Live API",
    version="0.1.0",
    description="Order dispatch and live tracking backend",
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

register_exception_handlers(app)
app.add_middleware(SlidingWindowRateLimitMiddleware)

app.include_router(eval_router.router)
app.include_router(orders_router.router)
app.include_router(payments_router.router)
app.include_router(riders_router.router)
app.include_router(tracking_router.router)
app.include_router(support_router.router)

STATIC_DIR = Path(__file__).resolve().parent / "static"
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    return RedirectResponse(url="/dashboard")


@app.get("/dashboard", include_in_schema=False)
async def dashboard() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html", media_type="text/html")


@app.get("/health", tags=["health"])
async def health_check() -> dict[str, str]:
    return {"status": "ok"}
