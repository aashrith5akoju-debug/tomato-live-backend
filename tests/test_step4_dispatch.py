import asyncio
import hashlib
import hmac
import json
import os
import time
import uuid
from collections.abc import AsyncIterator

import httpx
import pytest
import redis.asyncio as aioredis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.dispatch_lua import atomic_create_offer
from app.models import Actor

BASE_URL = os.getenv("TEST_BASE_URL", "http://127.0.0.1:8000")


def _assert_unified_error(body: dict, expected_code: str) -> None:
    assert "error" in body, f"Missing 'error' key in response: {body}"
    err = body["error"]
    assert err.get("code") == expected_code, f"Expected '{expected_code}', got '{err.get('code')}'"
    assert isinstance(err.get("message"), str) and err["message"]
    assert "details" in err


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


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=15.0) as ac:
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


async def _seed_actors(
    client: httpx.AsyncClient,
    *,
    lat: float,
    lng: float,
    riders: int = 2,
    rider_capacity: int = 2,
) -> dict:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": lat, "lng": lng},
            "rider_capacity": rider_capacity,
        },
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def _create_ready_order(
    client: httpx.AsyncClient,
    customer_token: str,
    restaurant_token: str,
    restaurant_id: str,
    delivery_lat: float,
    delivery_lng: float,
) -> str:
    resp = await client.post(
        "/api/orders",
        headers={**_auth_header(customer_token), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "restaurant_id": restaurant_id,
            "items": [{"name": "Masala Dosa", "price": 120.0}],
            "total": 120.0,
            "delivery_location": {"lat": delivery_lat, "lng": delivery_lng},
        },
    )
    assert resp.status_code == 201, resp.text
    order_id = resp.json()["id"]

    raw_wh = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 120.0},
        }
    ).encode("utf-8")
    wh = await client.post(
        "/api/payments/webhook",
        content=raw_wh,
        headers={"Content-Type": "application/json", "X-Signature": _sign_webhook(raw_wh)},
    )
    assert wh.status_code == 200, wh.text

    ready = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(restaurant_token),
        json={"status": "READY"},
    )
    assert ready.status_code == 200, ready.text
    return order_id


async def _ping_rider(
    client: httpx.AsyncClient,
    rider: dict,
    lat: float,
    lng: float,
) -> None:
    resp = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers=_auth_header(rider["token"]),
        json={"lat": lat, "lng": lng},
    )
    assert resp.status_code == 200, resp.text


async def _wait_for_offer(
    client: httpx.AsyncClient,
    rider: dict,
    order_id: str,
    timeout: float = 8.0,
) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        resp = await client.get(
            f"/api/riders/{rider['id']}/offers",
            headers=_auth_header(rider["token"]),
        )
        assert resp.status_code == 200, resp.text
        offers = resp.json().get("offers", [])
        for offer in offers:
            if offer["order_id"] == order_id:
                return offer
        await asyncio.sleep(0.2)
    raise AssertionError(f"Timed out waiting for offer for order {order_id} on rider {rider['id']}")


async def _cleanup_riders(redis_client: aioredis.Redis, riders: list[dict]) -> None:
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


async def test_nearest_rider_dispatch_and_offer_expiry_failover(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    redis_client: aioredis.Redis,
) -> None:
    # Isolated city coordinates so earlier tests cannot interfere within 15 km.
    base_lat, base_lng = 19.0760, 72.8777
    actors = await _seed_actors(client, lat=base_lat, lng=base_lng, riders=2, rider_capacity=2)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    close_rider, far_rider = actors["riders"][0], actors["riders"][1]

    # Pin restaurant exact coordinates for deterministic distance ordering.
    await db_session.execute(
        update(Actor)
        .where(Actor.id == restaurant["id"])
        .values(lat=base_lat, lng=base_lng)
    )
    await db_session.commit()

    try:
        # Place close_rider ~0.1 km away and far_rider ~4 km away.
        await _ping_rider(client, close_rider, base_lat + 0.001, base_lng + 0.001)
        await _ping_rider(client, far_rider, base_lat + 0.035, base_lng + 0.035)

        order_id = await _create_ready_order(
            client,
            customer["token"],
            restaurant["token"],
            restaurant["id"],
            base_lat + 0.01,
            base_lng + 0.01,
        )

        # Worker must offer to the closer rider first.
        first_offer = await _wait_for_offer(client, close_rider, order_id)
        assert set(first_offer.keys()) == {"offer_id", "order_id"}
        assert first_offer["order_id"] == order_id

        # Simulate 30s offer timeout expiry in Redis so expiry_loop re-queues immediately.
        past_ts = time.time() - 5.0
        await redis_client.hset(f"offer:{first_offer['offer_id']}", "expires_at", f"{past_ts:.3f}")
        await redis_client.zadd("offers:expiring", {first_offer["offer_id"]: past_ts})

        # Worker should fail over and offer the order to far_rider.
        second_offer = await _wait_for_offer(client, far_rider, order_id)
        assert second_offer["offer_id"] != first_offer["offer_id"]
        assert second_offer["order_id"] == order_id

        # Late accept by first rider must fail with 409 OFFER_EXPIRED.
        late_resp = await client.post(
            f"/api/riders/{close_rider['id']}/offers/{first_offer['offer_id']}/accept",
            headers=_auth_header(close_rider["token"]),
        )
        assert late_resp.status_code == 409, late_resp.text
        _assert_unified_error(late_resp.json(), "OFFER_EXPIRED")

        # Far rider accepts cleanly.
        accept_resp = await client.post(
            f"/api/riders/{far_rider['id']}/offers/{second_offer['offer_id']}/accept",
            headers=_auth_header(far_rider["token"]),
        )
        assert accept_resp.status_code == 200, accept_resp.text
        assert accept_resp.json() == {
            "offer_id": second_offer["offer_id"],
            "order_id": order_id,
            "rider_id": far_rider["id"],
            "status": "ASSIGNED",
        }

        # Wrong rider trying to pick up must receive 403 FORBIDDEN.
        wrong_pickup = await client.post(
            f"/api/orders/{order_id}/status",
            headers=_auth_header(close_rider["token"]),
            json={"status": "PICKED_UP"},
        )
        assert wrong_pickup.status_code == 403, wrong_pickup.text
        _assert_unified_error(wrong_pickup.json(), "FORBIDDEN")

        # Assigned rider picks up and delivers -> releases active_orders in Redis & Postgres.
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                headers=_auth_header(far_rider["token"]),
                json={"status": "PICKED_UP"},
            )
        ).status_code == 200
        assert (
            await client.post(
                f"/api/orders/{order_id}/status",
                headers=_auth_header(far_rider["token"]),
                json={"status": "DELIVERED"},
            )
        ).status_code == 200

        meta_after = await redis_client.hgetall(f"rider:meta:{far_rider['id']}")
        assert int(meta_after["active_orders"]) == 0
        db_rider = (
            await db_session.execute(select(Actor).where(Actor.id == far_rider["id"]))
        ).scalar_one()
        assert db_rider.active_orders == 0
    finally:
        await _cleanup_riders(redis_client, actors["riders"])


async def test_concurrent_accept_race_on_same_order(
    client: httpx.AsyncClient,
    redis_client: aioredis.Redis,
) -> None:
    base_lat, base_lng = 28.6139, 77.2090
    actors = await _seed_actors(client, lat=base_lat, lng=base_lng, riders=2, rider_capacity=2)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    rider_a, rider_b = actors["riders"][0], actors["riders"][1]

    try:
        # Keep riders offline so background worker does not interfere while we inject racing offers.
        order_id = await _create_ready_order(
            client,
            customer["token"],
            restaurant["token"],
            restaurant["id"],
            base_lat + 0.01,
            base_lng + 0.01,
        )
        await redis_client.lrem("dispatch:queue", 0, order_id)

        expires_at = time.time() + 30.0
        offer_a = str(uuid.uuid4())
        offer_b = str(uuid.uuid4())
        for offer_id, rider in ((offer_a, rider_a), (offer_b, rider_b)):
            await redis_client.hset(
                f"offer:{offer_id}",
                mapping={
                    "order_id": order_id,
                    "rider_id": rider["id"],
                    "expires_at": f"{expires_at:.3f}",
                },
            )
            await redis_client.expire(f"offer:{offer_id}", 35)
            await redis_client.sadd(f"rider:offers:{rider['id']}", offer_id)
            await redis_client.zadd("offers:expiring", {offer_id: expires_at})

        # Race 2 different riders accepting offers for the same order simultaneously.
        responses = await asyncio.gather(
            client.post(
                f"/api/riders/{rider_a['id']}/offers/{offer_a}/accept",
                headers=_auth_header(rider_a["token"]),
            ),
            client.post(
                f"/api/riders/{rider_b['id']}/offers/{offer_b}/accept",
                headers=_auth_header(rider_b["token"]),
            ),
        )
        statuses = sorted(r.status_code for r in responses)
        assert statuses == [200, 409], f"Expected [200, 409], got {statuses}: {[r.text for r in responses]}"

        loser = next(r for r in responses if r.status_code == 409)
        _assert_unified_error(loser.json(), "ORDER_ALREADY_ASSIGNED")
    finally:
        await _cleanup_riders(redis_client, actors["riders"])


async def test_concurrent_accept_enforces_rider_capacity(
    client: httpx.AsyncClient,
    redis_client: aioredis.Redis,
) -> None:
    base_lat, base_lng = 13.0827, 80.2707
    actors = await _seed_actors(client, lat=base_lat, lng=base_lng, riders=1, rider_capacity=2)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    rider = actors["riders"][0]

    try:
        # Rider online so atomic_create_offer succeeds, but keep order out of worker queue.
        await redis_client.set(f"rider:online:{rider['id']}", "1", ex=60)

        offer_ids: list[str] = []
        for idx in range(3):
            order_id = await _create_ready_order(
                client,
                customer["token"],
                restaurant["token"],
                restaurant["id"],
                base_lat + 0.01 * (idx + 1),
                base_lng + 0.01,
            )
            await redis_client.lrem("dispatch:queue", 0, order_id)
            offer_id = str(uuid.uuid4())
            res = await atomic_create_offer(
                redis_client,
                offer_id=offer_id,
                order_id=order_id,
                rider_id=rider["id"],
                expires_at=time.time() + 30.0,
            )
            assert res == 1, f"Failed to create offer #{idx + 1}: code={res}"
            offer_ids.append(offer_id)

        # Concurrently accept 3 distinct offers for a rider with capacity=2.
        responses = await asyncio.gather(
            *[
                client.post(
                    f"/api/riders/{rider['id']}/offers/{oid}/accept",
                    headers=_auth_header(rider["token"]),
                )
                for oid in offer_ids
            ]
        )
        statuses = sorted(r.status_code for r in responses)
        assert statuses == [200, 200, 409], (
            f"Expected [200, 200, 409], got {statuses}: {[r.text for r in responses]}"
        )

        rejected = next(r for r in responses if r.status_code == 409)
        _assert_unified_error(rejected.json(), "RIDER_CAPACITY_EXCEEDED")

        meta = await redis_client.hgetall(f"rider:meta:{rider['id']}")
        assert int(meta["active_orders"]) == 2
    finally:
        await _cleanup_riders(redis_client, actors["riders"])
