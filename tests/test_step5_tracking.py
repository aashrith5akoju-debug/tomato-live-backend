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
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.eta import calculate_eta_seconds
from app.models import Actor, Order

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


async def _iter_sse_events(response: httpx.Response) -> AsyncIterator[tuple[str, dict]]:
    event_name = "message"
    data_lines: list[str] = []
    async for line in response.aiter_lines():
        if line == "":
            if data_lines:
                yield event_name, json.loads("\n".join(data_lines))
                event_name = "message"
                data_lines = []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("event:"):
            event_name = line.split(":", 1)[1].strip()
        elif line.startswith("data:"):
            data_lines.append(line.split(":", 1)[1].strip())


def test_calculate_eta_seconds_stages() -> None:
    rest_lat, rest_lng = 12.9716, 77.5946
    del_lat, del_lng = 12.9916, 77.5946  # ~2.22 km north

    assert calculate_eta_seconds("DELIVERED", 12.98, 77.59, rest_lat, rest_lng, del_lat, del_lng) == 0
    assert calculate_eta_seconds("CANCELLED", 12.98, 77.59, rest_lat, rest_lng, del_lat, del_lng) == 0

    placed_eta = calculate_eta_seconds("PLACED", None, None, rest_lat, rest_lng, del_lat, del_lng)
    ready_unassigned = calculate_eta_seconds("READY", None, None, rest_lat, rest_lng, del_lat, del_lng)
    ready_assigned = calculate_eta_seconds("READY", 12.97, 77.5946, rest_lat, rest_lng, del_lat, del_lng)
    picked_far = calculate_eta_seconds("PICKED_UP", 12.9716, 77.5946, rest_lat, rest_lng, del_lat, del_lng)
    picked_near = calculate_eta_seconds("PICKED_UP", 12.9915, 77.5946, rest_lat, rest_lng, del_lat, del_lng)

    assert placed_eta is not None and placed_eta > 600
    assert ready_unassigned is not None and 300 < ready_unassigned < placed_eta
    assert ready_assigned is not None and ready_assigned > 120
    assert picked_far is not None and picked_near is not None
    assert picked_far > picked_near >= 30


async def test_sse_tracking_auth_snapshot_and_realtime_updates(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    redis_client: aioredis.Redis,
) -> None:
    rest_lat, rest_lng = 17.3850, 78.4867
    del_lat, del_lng = 17.4150, 78.4867  # ~3.34 km north

    seed = await client.post(
        "/api/eval/actors",
        json={
            "riders": 1,
            "restaurants": 1,
            "customers": 2,
            "near": {"lat": rest_lat, "lng": rest_lng},
        },
    )
    assert seed.status_code == 200, seed.text
    actors = seed.json()
    customer = actors["customers"][0]
    other_customer = actors["customers"][1]
    restaurant = actors["restaurants"][0]
    rider = actors["riders"][0]

    await db_session.execute(
        update(Actor).where(Actor.id == restaurant["id"]).values(lat=rest_lat, lng=rest_lng)
    )
    await db_session.commit()

    # Unknown order -> 404 ORDER_NOT_FOUND
    missing = await client.get(
        "/api/orders/does-not-exist/track",
        headers=_auth_header(customer["token"]),
    )
    assert missing.status_code == 404, missing.text
    _assert_unified_error(missing.json(), "ORDER_NOT_FOUND")

    create_resp = await client.post(
        "/api/orders",
        headers={**_auth_header(customer["token"]), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "Hyderabadi Biryani", "price": 299.0}],
            "total": 299.0,
            "delivery_location": {"lat": del_lat, "lng": del_lng},
        },
    )
    assert create_resp.status_code == 201, create_resp.text
    order_id = create_resp.json()["id"]

    # Unauthorized customer -> 403 FORBIDDEN
    unauth = await client.get(
        f"/api/orders/{order_id}/track",
        headers=_auth_header(other_customer["token"]),
    )
    assert unauth.status_code == 403, unauth.text
    _assert_unified_error(unauth.json(), "FORBIDDEN")

    # Pay via webhook -> PLACED -> ACCEPTED, then READY with rider assigned
    raw_wh = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 299.0},
        }
    ).encode("utf-8")
    assert (
        await client.post(
            "/api/payments/webhook",
            content=raw_wh,
            headers={"Content-Type": "application/json", "X-Signature": _sign_webhook(raw_wh)},
        )
    ).status_code == 200
    assert (
        await client.post(
            f"/api/orders/{order_id}/status",
            headers=_auth_header(restaurant["token"]),
            json={"status": "READY"},
        )
    ).status_code == 200
    await redis_client.lrem("dispatch:queue", 0, order_id)
    await db_session.execute(
        update(Order).where(Order.id == order_id).values(rider_id=rider["id"])
    )
    await db_session.commit()

    received: list[tuple[str, dict]] = []
    stream_ready = asyncio.Event()

    async def drive_updates() -> None:
        await stream_ready.wait()
        await asyncio.sleep(0.15)
        # Transition to PICKED_UP
        r1 = await client.post(
            f"/api/orders/{order_id}/status",
            headers=_auth_header(rider["token"]),
            json={"status": "PICKED_UP"},
        )
        assert r1.status_code == 200, r1.text

        await asyncio.sleep(0.1)
        # Ping farther location (at restaurant)
        l1 = await client.post(
            f"/api/riders/{rider['id']}/location",
            headers=_auth_header(rider["token"]),
            json={"lat": rest_lat, "lng": rest_lng},
        )
        assert l1.status_code == 200, l1.text

        await asyncio.sleep(0.1)
        # Ping closer location (~0.55 km from delivery)
        l2 = await client.post(
            f"/api/riders/{rider['id']}/location",
            headers=_auth_header(rider["token"]),
            json={"lat": del_lat - 0.005, "lng": del_lng},
        )
        assert l2.status_code == 200, l2.text

        await asyncio.sleep(0.1)
        # Transition to DELIVERED -> terminal event should close SSE stream
        r2 = await client.post(
            f"/api/orders/{order_id}/status",
            headers=_auth_header(rider["token"]),
            json={"status": "DELIVERED"},
        )
        assert r2.status_code == 200, r2.text

    driver = asyncio.create_task(drive_updates())
    try:
        async with client.stream(
            "GET",
            f"/api/orders/{order_id}/track",
            headers=_auth_header(customer["token"]),
        ) as resp:
            assert resp.status_code == 200
            assert resp.headers["content-type"].startswith("text/event-stream")
            assert resp.headers["cache-control"] == "no-cache"
            assert resp.headers["x-accel-buffering"] == "no"

            async def consume() -> None:
                async for event_type, payload in _iter_sse_events(resp):
                    received.append((event_type, payload))
                    if event_type == "snapshot":
                        stream_ready.set()

            await asyncio.wait_for(consume(), timeout=8.0)
        await driver
    finally:
        if not driver.done():
            driver.cancel()
        await redis_client.zrem("riders:geo", rider["id"])
        await redis_client.delete(
            f"rider:online:{rider['id']}",
            f"rider:meta:{rider['id']}",
            f"rider:pos:{rider['id']}",
            f"rider:active_orders:{rider['id']}",
        )

    assert len(received) >= 4, f"Expected snapshot + updates + delivered, got: {received}"

    first_type, snapshot = received[0]
    assert first_type == "snapshot"
    assert snapshot["type"] == "snapshot"
    assert snapshot["order_id"] == order_id
    assert snapshot["status"] == "READY"
    assert isinstance(snapshot["eta_seconds"], int) and snapshot["eta_seconds"] > 0

    loc_events = [p for t, p in received if t == "location_update"]
    assert len(loc_events) >= 2, f"Missing location_update events: {received}"
    assert loc_events[0]["lat"] == rest_lat
    assert loc_events[1]["lat"] == del_lat - 0.005
    assert loc_events[1]["eta_seconds"] < loc_events[0]["eta_seconds"]

    last_type, last_payload = received[-1]
    assert last_type == "status_update"
    assert last_payload["status"] == "DELIVERED"
    assert last_payload["eta_seconds"] == 0
