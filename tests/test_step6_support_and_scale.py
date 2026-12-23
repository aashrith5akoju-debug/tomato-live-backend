import asyncio
import hashlib
import hmac
import json
import os
import time
import uuid
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone

import httpx
import pytest
import redis.asyncio as aioredis
from fastapi import FastAPI
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.errors import register_exception_handlers
from app.models import Actor, Order, OrderEvent
from app.rate_limit import SlidingWindowRateLimitMiddleware

BASE_URL = os.getenv("TEST_BASE_URL", "http://127.0.0.1:8000")


def _auth_header(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _sign_webhook(raw_body: bytes) -> str:
    ts = int(time.time())
    sig = hmac.new(
        settings.webhook_secret.encode("utf-8"),
        f"{ts}.".encode("utf-8") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return f"t={ts},v1={sig}"


def _assert_unified_error(body: dict, expected_code: str) -> None:
    assert "error" in body, f"Missing 'error' key in response: {body}"
    err = body["error"]
    assert err.get("code") == expected_code, f"Expected '{expected_code}', got '{err.get('code')}'"
    assert isinstance(err.get("message"), str) and err["message"]
    assert "details" in err


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    limits = httpx.Limits(max_connections=120, max_keepalive_connections=60)
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=20.0, limits=limits) as ac:
        yield ac


@pytest.fixture
async def db_session() -> AsyncIterator[AsyncSession]:
    engine = create_async_engine(settings.database_url, poolclass=NullPool)
    session_factory = async_sessionmaker(bind=engine, class_=AsyncSession, expire_on_commit=False)
    try:
        async with session_factory() as session:
            yield session
    finally:
        await engine.dispose()


@pytest.fixture
async def redis_client() -> AsyncIterator[aioredis.Redis]:
    rc = aioredis.from_url(settings.redis_url, decode_responses=True)
    try:
        yield rc
    finally:
        await rc.aclose()


async def test_support_ask_grounded_and_delay_classification(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    redis_client: aioredis.Redis,
) -> None:
    seed = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 2,
            "near": {"lat": 12.9716, "lng": 77.5946},
        },
    )
    assert seed.status_code == 200, seed.text
    actors = seed.json()
    customer = actors["customers"][0]
    other_customer = actors["customers"][1]
    restaurant = actors["restaurants"][0]

    # Nonexistent order -> 404 ORDER_NOT_FOUND without hallucination
    missing = await client.post(
        "/api/support/ask",
        headers=_auth_header(customer["token"]),
        json={"order_id": "nonexistent-order", "question": "where is my order?"},
    )
    assert missing.status_code == 404, missing.text
    _assert_unified_error(missing.json(), "ORDER_NOT_FOUND")

    create_resp = await client.post(
        "/api/orders",
        headers={**_auth_header(customer["token"]), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "Veg Thali", "price": 210.0}],
            "total": 210.0,
            "delivery_location": {"lat": 12.990, "lng": 77.610},
        },
    )
    assert create_resp.status_code == 201, create_resp.text
    order_id = create_resp.json()["id"]

    # Other customer -> 403 FORBIDDEN
    forbidden = await client.post(
        "/api/support/ask",
        headers=_auth_header(other_customer["token"]),
        json={"order_id": order_id, "question": "where is my order?"},
    )
    assert forbidden.status_code == 403, forbidden.text
    _assert_unified_error(forbidden.json(), "FORBIDDEN")

    # Unpaid PLACED order -> PAYMENT_PENDING
    unpaid_resp = await client.post(
        "/api/support/ask",
        headers=_auth_header(customer["token"]),
        json={"order_id": order_id, "question": "where is my order?"},
    )
    assert unpaid_resp.status_code == 200, unpaid_resp.text
    unpaid_data = unpaid_resp.json()
    assert unpaid_data["status"] == "PLACED"
    assert unpaid_data["delay_classification"] == "PAYMENT_PENDING"
    assert isinstance(unpaid_data["eta_seconds"], int) and unpaid_data["eta_seconds"] > 0
    assert "PLACED" in unpaid_data["answer"]

    # Pay via webhook -> ACCEPTED (normal progression -> NO_DELAY)
    raw_wh = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 210.0},
        }
    ).encode("utf-8")
    assert (
        await client.post(
            "/api/payments/webhook",
            content=raw_wh,
            headers={"Content-Type": "application/json", "X-Signature": _sign_webhook(raw_wh)},
        )
    ).status_code == 200

    inflight = await client.post(
        "/api/support/ask",
        headers=_auth_header(customer["token"]),
        json={"order_id": order_id, "question": "where is my order?"},
    )
    assert inflight.status_code == 200, inflight.text
    inflight_data = inflight.json()
    assert inflight_data["status"] == "ACCEPTED"
    assert inflight_data["delay_classification"] == "NO_DELAY"
    assert "ACCEPTED" in inflight_data["answer"]
    assert "grounded_data" in inflight_data

    # Backdate ACCEPTED event by 20 minutes -> RESTAURANT_PREP_DELAY
    old_ts = datetime.now(timezone.utc) - timedelta(minutes=20)
    await db_session.execute(
        update(OrderEvent)
        .where(OrderEvent.order_id == order_id, OrderEvent.to_status == "ACCEPTED")
        .values(created_at=old_ts)
    )
    await db_session.commit()

    delayed = await client.post(
        "/api/support/ask",
        headers=_auth_header(customer["token"]),
        json={"order_id": order_id, "question": "why is it late?"},
    )
    assert delayed.status_code == 200, delayed.text
    delayed_data = delayed.json()
    assert delayed_data["status"] == "ACCEPTED"
    assert delayed_data["delay_classification"] == "RESTAURANT_PREP_DELAY"
    assert "RESTAURANT_PREP_DELAY" in delayed_data["answer"]

    # Transition to READY with unassigned rider & backdate > 2 mins -> NO_RIDER_AVAILABLE
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers=_auth_header(restaurant["token"]),
            json={"status": "READY"},
        )
    ).status_code == 200
    await redis_client.lrem("dispatch:queue", 0, order_id)
    await db_session.execute(
        update(OrderEvent)
        .where(OrderEvent.order_id == order_id, OrderEvent.to_status == "READY")
        .values(created_at=datetime.now(timezone.utc) - timedelta(minutes=5))
    )
    await db_session.commit()

    no_rider = await client.post(
        "/api/support/ask",
        headers=_auth_header(customer["token"]),
        json={"order_id": order_id, "question": "why is it late?"},
    )
    assert no_rider.status_code == 200, no_rider.text
    assert no_rider.json()["delay_classification"] == "NO_RIDER_AVAILABLE"


async def test_sliding_window_rate_limit_middleware(
    monkeypatch: pytest.MonkeyPatch,
    redis_client: aioredis.Redis,
) -> None:
    test_app = FastAPI()
    register_exception_handlers(test_app)
    test_app.add_middleware(SlidingWindowRateLimitMiddleware)
    test_app.state.redis = redis_client

    @test_app.get("/api/ping-limit")
    async def ping_limit() -> dict[str, str]:
        return {"ok": "true"}

    monkeypatch.setattr(settings, "enable_eval_hook", False)
    monkeypatch.setattr(settings, "rate_limit_per_min", 3)

    key_pattern = "ratelimit:/api/ping-limit:*"
    old_keys = await redis_client.keys(key_pattern)
    if old_keys:
        await redis_client.delete(*old_keys)

    try:
        transport = httpx.ASGITransport(app=test_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            for idx in range(3):
                r = await ac.get("/api/ping-limit")
                assert r.status_code == 200, r.text
                assert r.headers["x-ratelimit-limit"] == "3"
                assert r.headers["x-ratelimit-remaining"] == str(2 - idx)

            blocked = await ac.get("/api/ping-limit")
            assert blocked.status_code == 429, blocked.text
            assert blocked.headers["x-ratelimit-limit"] == "3"
            assert blocked.headers["x-ratelimit-remaining"] == "0"
            _assert_unified_error(blocked.json(), "RATE_LIMIT_EXCEEDED")
    finally:
        cleanup_keys = await redis_client.keys(key_pattern)
        if cleanup_keys:
            await redis_client.delete(*cleanup_keys)


async def test_g1_100_riders_300_concurrent_orders(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    redis_client: aioredis.Redis,
) -> None:
    # Isolated city coordinates (Kolkata) far outside 15 km radius of all other tests.
    base_lat, base_lng = 22.5726, 88.3639
    num_riders = 100
    num_orders = 300
    rider_capacity = 3

    seed = await client.post(
        "/api/eval/actors",
        json={
            "riders": num_riders,
            "restaurants": 10,
            "customers": 20,
            "near": {"lat": base_lat, "lng": base_lng},
            "rider_capacity": rider_capacity,
        },
    )
    assert seed.status_code == 200, seed.text
    actors = seed.json()
    riders = actors["riders"]
    restaurants = actors["restaurants"]
    customers = actors["customers"]

    order_ids: list[str] = []
    assigned_count = 0

    try:
        # Ping all 100 riders online around the restaurant cluster.
        ping_sem = asyncio.Semaphore(25)

        async def ping_one(idx: int, rider: dict) -> None:
            async with ping_sem:
                resp = await client.post(
                    f"/api/riders/{rider['id']}/location",
                    headers=_auth_header(rider["token"]),
                    json={
                        "lat": base_lat + (idx % 10) * 0.001,
                        "lng": base_lng + (idx // 10) * 0.001,
                    },
                )
                assert resp.status_code == 200, resp.text

        await asyncio.gather(*(ping_one(i, r) for i, r in enumerate(riders)))

        # Fire 300 concurrent orders: PLACED -> payment.succeeded -> READY.
        create_sem = asyncio.Semaphore(25)

        async def launch_order(idx: int) -> str:
            async with create_sem:
                customer = customers[idx % len(customers)]
                restaurant = restaurants[idx % len(restaurants)]
                resp = await client.post(
                    "/api/orders",
                    headers={**_auth_header(customer["token"]), "Idempotency-Key": str(uuid.uuid4())},
                    json={
                        "restaurant_id": restaurant["id"],
                        "items": [{"name": "Roll", "price": 100.0}],
                        "total": 100.0,
                        "delivery_location": {
                            "lat": base_lat + 0.01,
                            "lng": base_lng + 0.01,
                        },
                    },
                )
                assert resp.status_code == 201, resp.text
                oid = resp.json()["id"]

                raw_wh = json.dumps(
                    {
                        "id": f"evt_{uuid.uuid4().hex}",
                        "type": "payment.succeeded",
                        "data": {"order_id": oid, "amount": 100.0},
                    }
                ).encode("utf-8")
                wh = await client.post(
                    "/api/payments/webhook",
                    content=raw_wh,
                    headers={"Content-Type": "application/json", "X-Signature": _sign_webhook(raw_wh)},
                )
                assert wh.status_code == 200, wh.text

                ready = await client.post(
                    f"/api/orders/{oid}/status",
                    headers=_auth_header(restaurant["token"]),
                    json={"status": "READY"},
                )
                assert ready.status_code == 200, ready.text
                return oid

        order_ids = list(await asyncio.gather(*(launch_order(i) for i in range(num_orders))))
        assert len(order_ids) == num_orders

        # Fast concurrent rider acceptance pass across all 100 riders.
        accept_sem = asyncio.Semaphore(30)
        stop_accept = asyncio.Event()

        async def accept_worker(rider: dict) -> None:
            nonlocal assigned_count
            while not stop_accept.is_set():
                async with accept_sem:
                    offers_resp = await client.get(
                        f"/api/riders/{rider['id']}/offers",
                        headers=_auth_header(rider["token"]),
                    )
                    if offers_resp.status_code == 200:
                        for offer in offers_resp.json().get("offers", []):
                            acc = await client.post(
                                f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",
                                headers=_auth_header(rider["token"]),
                            )
                            if acc.status_code == 200:
                                assigned_count += 1
                await asyncio.sleep(0.15)

        accept_tasks = [asyncio.create_task(accept_worker(r)) for r in riders]
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline and assigned_count < num_orders:
            await asyncio.sleep(0.5)
        stop_accept.set()
        await asyncio.gather(*accept_tasks, return_exceptions=True)

        assert assigned_count > 0, "Expected dispatch worker to assign orders to riders"

        # 1. Zero orders assigned to more than one rider.
        dup_assignments = (
            await db_session.execute(
                select(OrderEvent.order_id, func.count(OrderEvent.id))
                .where(
                    OrderEvent.order_id.in_(order_ids),
                    OrderEvent.reason == "rider_assigned",
                )
                .group_by(OrderEvent.order_id)
                .having(func.count(OrderEvent.id) > 1)
            )
        ).all()
        assert dup_assignments == [], f"Double-assigned orders found: {dup_assignments}"

        # 2. Zero riders exceeding rider_capacity in Postgres or Redis.
        rider_ids = [r["id"] for r in riders]
        db_riders = (
            await db_session.execute(select(Actor).where(Actor.id.in_(rider_ids)))
        ).scalars().all()
        for db_r in db_riders:
            assert db_r.active_orders <= (db_r.capacity or rider_capacity), (
                f"Rider {db_r.id} exceeded DB capacity: {db_r.active_orders}/{db_r.capacity}"
            )

        order_counts = dict(
            (
                await db_session.execute(
                    select(Order.rider_id, func.count(Order.id))
                    .where(Order.id.in_(order_ids), Order.rider_id.is_not(None))
                    .group_by(Order.rider_id)
                )
            ).all()
        )
        for rid, count in order_counts.items():
            assert count <= rider_capacity, f"Rider {rid} assigned {count} orders (> {rider_capacity})"

        for rid in rider_ids:
            meta = await redis_client.hgetall(f"rider:meta:{rid}")
            assert meta and int(meta["active_orders"]) <= int(meta["capacity"]), (
                f"Rider {rid} exceeded Redis capacity: {meta}"
            )
    finally:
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
