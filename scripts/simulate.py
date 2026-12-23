import argparse
import asyncio
import hashlib
import hmac
import json
import os
import random
import sys
import time
import uuid
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import httpx
import redis.asyncio as aioredis
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.models import Actor, Order, OrderEvent


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _sign_webhook(raw_body: bytes) -> str:
    ts = int(time.time())
    sig = hmac.new(
        settings.webhook_secret.encode("utf-8"),
        f"{ts}.".encode("utf-8") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={sig}"


async def run_simulation(
    *,
    base_url: str,
    num_riders: int,
    num_orders: int,
    num_restaurants: int,
    num_customers: int,
    rider_capacity: int,
    ping_interval: float,
    max_runtime_seconds: float,
) -> dict:
    base_lat = 12.9716 + random.uniform(2.0, 6.0)
    base_lng = 77.5946 + random.uniform(2.0, 6.0)

    stats = {
        "orders_created": 0,
        "orders_ready": 0,
        "orders_assigned": 0,
        "orders_delivered": 0,
        "location_pings_sent": 0,
        "accept_conflicts_409": 0,
        "double_assignments": 0,
        "db_capacity_violations": 0,
        "redis_capacity_violations": 0,
    }

    stop_event = asyncio.Event()
    rider_positions: dict[str, list[float]] = {}
    rider_targets: dict[str, tuple[float, float]] = {}
    order_restaurant_token: dict[str, str] = {}
    order_ids: list[str] = []
    start_time = time.monotonic()

    limits = httpx.Limits(max_connections=80, max_keepalive_connections=20)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        poll_sem = asyncio.Semaphore(20)
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": num_customers,
                "near": {"lat": base_lat, "lng": base_lng},
                "rider_capacity": rider_capacity,
            },
        )
        seed_resp.raise_for_status()
        actors = seed_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        for r in riders:
            lat = base_lat + random.uniform(-0.02, 0.02)
            lng = base_lng + random.uniform(-0.02, 0.02)
            rider_positions[r["id"]] = [lat, lng]
            rider_targets[r["id"]] = (
                base_lat + random.uniform(-0.02, 0.02),
                base_lng + random.uniform(-0.02, 0.02),
            )

        async def move_and_ping_rider(rider: dict) -> None:
            rid = rider["id"]
            while not stop_event.is_set():
                cur_lat, cur_lng = rider_positions[rid]
                tgt_lat, tgt_lng = rider_targets[rid]
                step = 0.25
                next_lat = cur_lat + (tgt_lat - cur_lat) * step
                next_lng = cur_lng + (tgt_lng - cur_lng) * step
                if abs(tgt_lat - next_lat) < 0.0005 and abs(tgt_lng - next_lng) < 0.0005:
                    rider_targets[rid] = (
                        base_lat + random.uniform(-0.02, 0.02),
                        base_lng + random.uniform(-0.02, 0.02),
                    )
                rider_positions[rid] = [next_lat, next_lng]
                try:
                    resp = await client.post(
                        f"/api/riders/{rid}/location",
                        headers=_auth(rider["token"]),
                        json={"lat": round(next_lat, 6), "lng": round(next_lng, 6)},
                    )
                    if resp.status_code == 200:
                        stats["location_pings_sent"] += 1
                except httpx.HTTPError:
                    pass
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=ping_interval)
                except TimeoutError:
                    pass

        async def complete_order_delivery(rider: dict, order_id: str) -> None:
            try:
                await asyncio.sleep(random.uniform(0.15, 0.45))
                p = await client.post(
                    f"/api/orders/{order_id}/status",
                    headers=_auth(rider["token"]),
                    json={"status": "PICKED_UP"},
                )
                if p.status_code != 200:
                    return
                await asyncio.sleep(random.uniform(0.15, 0.45))
                d = await client.post(
                    f"/api/orders/{order_id}/status",
                    headers=_auth(rider["token"]),
                    json={"status": "DELIVERED"},
                )
                if d.status_code == 200:
                    stats["orders_delivered"] += 1
            except httpx.HTTPError:
                pass

        delivery_tasks: list[asyncio.Task] = []

        async def rider_dispatch_loop(rider: dict) -> None:
            rid = rider["id"]
            while not stop_event.is_set():
                try:
                    async with poll_sem:
                        resp = await client.get(
                            f"/api/riders/{rid}/offers",
                            headers=_auth(rider["token"]),
                        )
                        if resp.status_code == 200:
                            offers = resp.json().get("offers", [])
                            for offer in offers:
                                acc = await client.post(
                                    f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                                    headers=_auth(rider["token"]),
                                )
                                if acc.status_code == 200:
                                    stats["orders_assigned"] += 1
                                    task = asyncio.create_task(
                                        complete_order_delivery(rider, offer["order_id"])
                                    )
                                    delivery_tasks.append(task)
                                elif acc.status_code == 409:
                                    stats["accept_conflicts_409"] += 1
                except httpx.HTTPError:
                    pass
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=0.6)
                except TimeoutError:
                    pass

        # Start initial rider GPS pings so riders are online and indexed in riders:geo.
        initial_sem = asyncio.Semaphore(25)

        async def initial_ping(r: dict) -> None:
            async with initial_sem:
                lat, lng = rider_positions[r["id"]]
                resp = await client.post(
                    f"/api/riders/{r['id']}/location",
                    headers=_auth(r["token"]),
                    json={"lat": round(lat, 6), "lng": round(lng, 6)},
                )
                if resp.status_code == 200:
                    stats["location_pings_sent"] += 1

        await asyncio.gather(*(initial_ping(r) for r in riders))

        ping_tasks = [asyncio.create_task(move_and_ping_rider(r)) for r in riders]
        offer_tasks = [asyncio.create_task(rider_dispatch_loop(r)) for r in riders]

        create_sem = asyncio.Semaphore(20)

        async def _post_with_retry(url: str, **kwargs) -> httpx.Response:
            for attempt in range(3):
                try:
                    return await client.post(url, **kwargs)
                except httpx.TransportError:
                    if attempt == 2:
                        raise
                    await asyncio.sleep(0.1 * (attempt + 1))
            raise RuntimeError("Unreachable")

        async def create_and_ready_order(idx: int) -> None:
            async with create_sem:
                customer = customers[idx % len(customers)]
                restaurant = restaurants[idx % len(restaurants)]
                resp = await _post_with_retry(
                    "/api/orders",
                    headers={**_auth(customer["token"]), "Idempotency-Key": str(uuid.uuid4())},
                    json={
                        "restaurant_id": restaurant["id"],
                        "items": [{"name": f"Dish-{idx % 12}", "price": 150.0}],
                        "total": 150.0,
                        "delivery_location": {
                            "lat": round(base_lat + random.uniform(-0.02, 0.02), 6),
                            "lng": round(base_lng + random.uniform(-0.02, 0.02), 6),
                        },
                    },
                )
                resp.raise_for_status()
                order_id = resp.json()["id"]
                order_ids.append(order_id)
                order_restaurant_token[order_id] = restaurant["token"]
                stats["orders_created"] += 1

                raw_wh = json.dumps(
                    {
                        "id": f"evt_{uuid.uuid4().hex}",
                        "type": "payment.succeeded",
                        "data": {"order_id": order_id, "amount": 150.0},
                    }
                ).encode("utf-8")
                wh = await _post_with_retry(
                    "/api/payments/webhook",
                    content=raw_wh,
                    headers={"Content-Type": "application/json", "X-Signature": _sign_webhook(raw_wh)},
                )
                wh.raise_for_status()

                ready = await _post_with_retry(
                    f"/api/orders/{order_id}/status",
                    headers=_auth(restaurant["token"]),
                    json={"status": "READY"},
                )
                ready.raise_for_status()
                stats["orders_ready"] += 1

        await asyncio.gather(*(create_and_ready_order(i) for i in range(num_orders)))

        deadline = time.monotonic() + max_runtime_seconds
        while time.monotonic() < deadline and stats["orders_delivered"] < num_orders:
            await asyncio.sleep(0.5)

        stop_event.set()
        await asyncio.gather(*ping_tasks, *offer_tasks, return_exceptions=True)
        if delivery_tasks:
            await asyncio.gather(*delivery_tasks, return_exceptions=True)

        # Verify integrity invariants in PostgreSQL and Redis.
        engine = create_async_engine(settings.database_url, poolclass=NullPool)
        session_factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
        redis_client = aioredis.from_url(settings.redis_url, decode_responses=True)
        try:
            async with session_factory() as session:
                if order_ids:
                    dup_rows = (
                        await session.execute(
                            select(OrderEvent.order_id, func.count(OrderEvent.id))
                            .where(
                                OrderEvent.order_id.in_(order_ids),
                                OrderEvent.reason == "rider_assigned",
                            )
                            .group_by(OrderEvent.order_id)
                            .having(func.count(OrderEvent.id) > 1)
                        )
                    ).all()
                    stats["double_assignments"] = len(dup_rows)

                rider_ids = [r["id"] for r in riders]
                db_riders = (
                    await session.execute(select(Actor).where(Actor.id.in_(rider_ids)))
                ).scalars().all()
                for db_r in db_riders:
                    cap = db_r.capacity if db_r.capacity is not None else rider_capacity
                    if db_r.active_orders > cap:
                        stats["db_capacity_violations"] += 1

                for rid in rider_ids:
                    meta = await redis_client.hgetall(f"rider:meta:{rid}")
                    if meta:
                        active = int(meta.get("active_orders", 0))
                        cap = int(meta.get("capacity", rider_capacity))
                        if active > cap:
                            stats["redis_capacity_violations"] += 1

            # Clean up simulated riders from Redis so subsequent runs start fresh.
            for r in riders:
                rid = r["id"]
                await redis_client.zrem("riders:geo", rid)
                await redis_client.delete(
                    f"rider:online:{rid}",
                    f"rider:meta:{rid}",
                    f"rider:pos:{rid}",
                    f"rider:offers:{rid}",
                    f"rider:active_orders:{rid}",
                )
        finally:
            await redis_client.aclose()
            await engine.dispose()

    stats["elapsed_seconds"] = round(time.monotonic() - start_time, 2)
    return stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live 100-rider / 200+ order simulator")
    parser.add_argument("--base-url", default=os.getenv("TEST_BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=240)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--capacity", type=int, default=3)
    parser.add_argument("--ping-interval", type=float, default=5.0)
    parser.add_argument("--max-runtime", type=float, default=45.0)
    args = parser.parse_args()

    result = asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_riders=args.riders,
            num_orders=args.orders,
            num_restaurants=args.restaurants,
            num_customers=args.customers,
            rider_capacity=args.capacity,
            ping_interval=args.ping_interval,
            max_runtime_seconds=args.max_runtime,
        )
    )
    print("=== Tomato Live Simulation Summary ===")
    for k, v in result.items():
        print(f"  {k}: {v}")

    assert result["double_assignments"] == 0, "Double assignment detected!"
    assert result["db_capacity_violations"] == 0, "DB capacity violation detected!"
    assert result["redis_capacity_violations"] == 0, "Redis capacity violation detected!"


if __name__ == "__main__":
    main()
