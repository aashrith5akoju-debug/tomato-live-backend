import asyncio
import logging
import signal
import time
import uuid

import redis.asyncio as aioredis
from sqlalchemy import select

from app.config import settings
from app.database import AsyncSessionLocal, engine
from app.dispatch_lua import (
    OFFER_TTL_SECONDS,
    atomic_create_offer,
    atomic_expire_offer,
)
from app.models import Actor, Order

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
logger = logging.getLogger("tomato.worker")

DISPATCH_QUEUE_KEY = "dispatch:queue"
RIDERS_GEO_KEY = "riders:geo"
OFFERS_EXPIRING_KEY = "offers:expiring"
SEARCH_RADIUS_KM = 15
EXPIRY_POLL_INTERVAL_SECONDS = 0.5
RETRY_DELAY_SECONDS = 0.5
MAX_DISPATCH_RETRIES = 120


async def _ensure_rider_meta(
    redis_client: aioredis.Redis,
    rider_id: str,
) -> tuple[int, int] | None:
    meta_key = f"rider:meta:{rider_id}"
    meta = await redis_client.hgetall(meta_key)
    if meta and "capacity" in meta:
        return int(meta["capacity"]), int(meta.get("active_orders", 0))

    async with AsyncSessionLocal() as session:
        actor = (
            await session.execute(select(Actor).where(Actor.id == rider_id))
        ).scalar_one_or_none()
    if actor is None or actor.role != "rider":
        return None

    capacity = actor.capacity if actor.capacity is not None else 2
    active_orders = actor.active_orders or 0
    await redis_client.hsetnx(meta_key, "capacity", str(capacity))
    await redis_client.hsetnx(meta_key, "active_orders", str(active_orders))
    meta = await redis_client.hgetall(meta_key)
    return int(meta.get("capacity", capacity)), int(meta.get("active_orders", active_orders))


async def _delayed_requeue(
    redis_client: aioredis.Redis,
    order_id: str,
    stop_event: asyncio.Event,
) -> None:
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=RETRY_DELAY_SECONDS)
    except TimeoutError:
        if not stop_event.is_set():
            await redis_client.lpush(DISPATCH_QUEUE_KEY, order_id)


async def _handle_dispatch_order(
    redis_client: aioredis.Redis,
    order_id: str,
    stop_event: asyncio.Event,
    retry_tasks: set[asyncio.Task[None]],
) -> None:
    async with AsyncSessionLocal() as session:
        order = (
            await session.execute(select(Order).where(Order.id == order_id))
        ).scalar_one_or_none()
        if order is None or order.status != "READY" or order.rider_id is not None:
            return
        restaurant = (
            await session.execute(select(Actor).where(Actor.id == order.restaurant_id))
        ).scalar_one_or_none()

    if restaurant is None or restaurant.lat is None or restaurant.lng is None:
        logger.warning("Skipping order %s: restaurant %s missing coordinates", order_id, order.restaurant_id)
        return

    if await redis_client.exists(f"order:assigned:{order_id}"):
        return
    if await redis_client.exists(f"order:pending_offer:{order_id}"):
        return

    candidates = await redis_client.geosearch(
        RIDERS_GEO_KEY,
        longitude=restaurant.lng,
        latitude=restaurant.lat,
        radius=SEARCH_RADIUS_KM,
        unit="km",
        sort="ASC",
    )

    for candidate in candidates:
        rider_id = str(candidate)
        if not await redis_client.exists(f"rider:online:{rider_id}"):
            continue
        if await redis_client.sismember(f"order:tried_riders:{order_id}", rider_id):
            continue

        meta = await _ensure_rider_meta(redis_client, rider_id)
        if meta is None:
            continue
        capacity, active_orders = meta
        if active_orders >= capacity:
            continue

        offer_id = str(uuid.uuid4())
        expires_at = time.time() + OFFER_TTL_SECONDS
        res = await atomic_create_offer(
            redis_client,
            offer_id=offer_id,
            order_id=order_id,
            rider_id=rider_id,
            expires_at=expires_at,
        )
        if res == 1:
            await redis_client.delete(f"dispatch:retries:{order_id}")
            logger.info("Created offer %s for order %s -> rider %s", offer_id, order_id, rider_id)
            return
        if res in (-1, -2):
            return

    retry_key = f"dispatch:retries:{order_id}"
    retries = await redis_client.incr(retry_key)
    await redis_client.expire(retry_key, 300)
    if retries <= MAX_DISPATCH_RETRIES:
        task = asyncio.create_task(_delayed_requeue(redis_client, order_id, stop_event))
        retry_tasks.add(task)
        task.add_done_callback(retry_tasks.discard)
    else:
        logger.warning("Order %s exceeded max dispatch retries (%d)", order_id, MAX_DISPATCH_RETRIES)


async def dispatch_loop(redis_client: aioredis.Redis, stop_event: asyncio.Event) -> None:
    retry_tasks: set[asyncio.Task[None]] = set()
    try:
        while not stop_event.is_set():
            try:
                item = await redis_client.brpop(DISPATCH_QUEUE_KEY, timeout=1)
                if item is None:
                    continue
                _queue_name, order_id = item
                await _handle_dispatch_order(redis_client, str(order_id), stop_event, retry_tasks)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Error in dispatch_loop")
                await asyncio.sleep(0.5)
    finally:
        for task in list(retry_tasks):
            task.cancel()
        if retry_tasks:
            await asyncio.gather(*retry_tasks, return_exceptions=True)


async def expiry_loop(redis_client: aioredis.Redis, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            now = time.time()
            expired_offer_ids = await redis_client.zrangebyscore(
                OFFERS_EXPIRING_KEY, "-inf", now
            )
            for offer_id in expired_offer_ids:
                expired, order_id, rider_id = await atomic_expire_offer(
                    redis_client,
                    offer_id=str(offer_id),
                    now=now,
                )
                if not expired or not order_id:
                    continue

                logger.info(
                    "Offer %s expired for order %s (rider %s)",
                    offer_id,
                    order_id,
                    rider_id,
                )
                async with AsyncSessionLocal() as session:
                    order = (
                        await session.execute(select(Order).where(Order.id == order_id))
                    ).scalar_one_or_none()
                    if order is not None and order.status == "READY" and order.rider_id is None:
                        await redis_client.lpush(DISPATCH_QUEUE_KEY, order_id)
                        logger.info("Re-queued order %s after offer expiry", order_id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Error in expiry_loop")

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=EXPIRY_POLL_INTERVAL_SECONDS)
        except TimeoutError:
            pass


async def run_worker() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    redis_client = aioredis.from_url(settings.redis_url, decode_responses=True)
    logger.info("Connecting worker to Redis at %s", settings.redis_url)

    try:
        await redis_client.ping()
        logger.info("Tomato Live dispatch worker started (dispatch_loop + expiry_loop)")
        await asyncio.gather(
            dispatch_loop(redis_client, stop_event),
            expiry_loop(redis_client, stop_event),
        )
    finally:
        await redis_client.aclose()
        await engine.dispose()
        logger.info("Tomato Live worker stopped cleanly")


def main() -> None:
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
