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
from app.models import Order, OrderEvent

BASE_URL = os.getenv("TEST_BASE_URL", "http://127.0.0.1:8000")


def _assert_unified_error(body: dict, expected_code: str) -> None:
    assert "error" in body, f"Missing 'error' key in response: {body}"
    err = body["error"]
    assert err.get("code") == expected_code, f"Expected '{expected_code}', got '{err.get('code')}'"
    assert isinstance(err.get("message"), str) and err["message"]
    assert "details" in err


def _auth_header(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _sign_webhook(raw_body: bytes, timestamp: int | None = None, secret: str | None = None) -> str:
    ts = timestamp if timestamp is not None else int(time.time())
    key = (secret if secret is not None else settings.webhook_secret).encode("utf-8")
    sig = hmac.new(key, f"{ts}.".encode("utf-8") + raw_body, hashlib.sha256).hexdigest()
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


async def _seed_actors(client: httpx.AsyncClient, riders: int = 1) -> dict:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
        },
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def _create_order(client: httpx.AsyncClient, customer_token: str, restaurant_id: str) -> dict:
    resp = await client.post(
        "/api/orders",
        headers={**_auth_header(customer_token), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "restaurant_id": restaurant_id,
            "items": [{"name": "Paneer Tikka", "price": 250.0}],
            "total": 250.0,
            "delivery_location": {"lat": 12.985, "lng": 77.610},
        },
    )
    assert resp.status_code == 201, resp.text
    return resp.json()


async def test_webhook_rejects_forged_and_missing_signature(client: httpx.AsyncClient) -> None:
    payload = {
        "id": f"evt_{uuid.uuid4().hex}",
        "type": "payment.succeeded",
        "data": {"order_id": "nonexistent", "amount": 250.0},
    }
    raw_body = json.dumps(payload).encode("utf-8")

    # Missing X-Signature -> 401 INVALID_SIGNATURE
    missing_resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json"},
    )
    assert missing_resp.status_code == 401, missing_resp.text
    _assert_unified_error(missing_resp.json(), "INVALID_SIGNATURE")

    # Forged signature -> 401 INVALID_SIGNATURE
    forged_sig = _sign_webhook(raw_body, secret="wrong_secret")
    forged_resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": forged_sig},
    )
    assert forged_resp.status_code == 401, forged_resp.text
    _assert_unified_error(forged_resp.json(), "INVALID_SIGNATURE")


async def test_webhook_rejects_stale_timestamp(client: httpx.AsyncClient) -> None:
    payload = {
        "id": f"evt_{uuid.uuid4().hex}",
        "type": "payment.succeeded",
        "data": {"order_id": "nonexistent", "amount": 250.0},
    }
    raw_body = json.dumps(payload).encode("utf-8")
    stale_ts = int(time.time()) - 600  # 10 minutes ago
    sig = _sign_webhook(raw_body, timestamp=stale_ts)

    resp = await client.post(
        "/api/payments/webhook",
        content=raw_body,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )
    assert resp.status_code == 400, resp.text
    _assert_unified_error(resp.json(), "STALE_WEBHOOK_TIMESTAMP")


async def test_accepting_unpaid_order_returns_payment_required(client: httpx.AsyncClient) -> None:
    actors = await _seed_actors(client, riders=0)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    order = await _create_order(client, customer["token"], restaurant["id"])
    assert order["payment_status"] == "PENDING"

    resp = await client.post(
        f"/api/orders/{order['id']}/status",
        headers=_auth_header(restaurant["token"]),
        json={"status": "ACCEPTED"},
    )
    assert resp.status_code == 409, resp.text
    _assert_unified_error(resp.json(), "PAYMENT_REQUIRED")


async def test_valid_payment_webhook_and_idempotent_replay(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
) -> None:
    actors = await _seed_actors(client, riders=0)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    order = await _create_order(client, customer["token"], restaurant["id"])
    order_id = order["id"]

    event_id = f"evt_{uuid.uuid4().hex}"
    payload = {
        "id": event_id,
        "type": "payment.succeeded",
        "data": {"order_id": order_id, "amount": 250.0},
    }
    # Deliberately use non-canonical spacing to ensure exact raw bytes are verified.
    raw_body = json.dumps(payload, indent=2).encode("utf-8")
    headers = {
        "Content-Type": "application/json",
        "X-Signature": _sign_webhook(raw_body),
    }

    first = await client.post("/api/payments/webhook", content=raw_body, headers=headers)
    assert first.status_code == 200, first.text
    assert first.json()["status"] == "processed"
    assert first.json()["event_id"] == event_id

    fetched = await client.get(f"/api/orders/{order_id}", headers=_auth_header(customer["token"]))
    assert fetched.status_code == 200, fetched.text
    assert fetched.json()["payment_status"] == "PAID"
    assert fetched.json()["status"] == "ACCEPTED"

    # Replay the exact same webhook event ID -> idempotent no-op
    replay = await client.post("/api/payments/webhook", content=raw_body, headers=headers)
    assert replay.status_code == 200, replay.text
    assert replay.json() == {"status": "already_processed", "event_id": event_id}

    # Verify exactly 2 order_events rows: (None, PLACED) and (PLACED, ACCEPTED)
    events = (
        await db_session.execute(
            select(OrderEvent)
            .where(OrderEvent.order_id == order_id)
            .order_by(OrderEvent.id.asc())
        )
    ).scalars().all()
    assert [(e.from_status, e.to_status) for e in events] == [
        (None, "PLACED"),
        ("PLACED", "ACCEPTED"),
    ]
    assert events[1].reason == "payment.succeeded"


async def test_rider_location_updates_redis_and_publishes_tracking_event(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    redis_client: aioredis.Redis,
) -> None:
    actors = await _seed_actors(client, riders=2)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    rider = actors["riders"][0]
    other_rider = actors["riders"][1]

    # Rider cannot update another rider's location -> 403 FORBIDDEN
    forbidden = await client.post(
        f"/api/riders/{other_rider['id']}/location",
        headers=_auth_header(rider["token"]),
        json={"lat": 12.972, "lng": 77.595},
    )
    assert forbidden.status_code == 403, forbidden.text
    _assert_unified_error(forbidden.json(), "FORBIDDEN")

    # Invalid coordinates -> 422 VALIDATION_ERROR
    invalid = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers=_auth_header(rider["token"]),
        json={"lat": 95.0, "lng": 77.595},
    )
    assert invalid.status_code == 422, invalid.text
    _assert_unified_error(invalid.json(), "VALIDATION_ERROR")

    # Create order, pay via signed webhook, move to READY -> PICKED_UP by rider
    order = await _create_order(client, customer["token"], restaurant["id"])
    order_id = order["id"]
    raw_wh = json.dumps(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": order_id, "amount": 250.0},
        }
    ).encode("utf-8")
    wh_resp = await client.post(
        "/api/payments/webhook",
        content=raw_wh,
        headers={"Content-Type": "application/json", "X-Signature": _sign_webhook(raw_wh)},
    )
    assert wh_resp.status_code == 200, wh_resp.text

    ready_resp = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(restaurant["token"]),
        json={"status": "READY"},
    )
    assert ready_resp.status_code == 200, ready_resp.text
    await redis_client.lrem("dispatch:queue", 0, order_id)

    await db_session.execute(
        update(Order).where(Order.id == order_id).values(rider_id=rider["id"])
    )
    await db_session.commit()

    pickup_resp = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(rider["token"]),
        json={"status": "PICKED_UP"},
    )
    assert pickup_resp.status_code == 200, pickup_resp.text

    # Subscribe to track:order:{order_id} before posting rider location
    pubsub = redis_client.pubsub()
    await pubsub.subscribe(f"track:order:{order_id}")
    try:
        lat, lng = 12.9725, 77.5965
        loc_resp = await client.post(
            f"/api/riders/{rider['id']}/location",
            headers=_auth_header(rider["token"]),
            json={"lat": lat, "lng": lng},
        )
        assert loc_resp.status_code == 200, loc_resp.text
        assert loc_resp.json() == {
            "rider_id": rider["id"],
            "lat": lat,
            "lng": lng,
            "online_ttl": 60,
        }

        # Verify Redis GEO entry (Redis returns (lng, lat))
        pos = await redis_client.geopos("riders:geo", rider["id"])
        assert pos and pos[0] is not None
        geo_lng, geo_lat = pos[0]
        assert abs(float(geo_lng) - lng) < 0.001
        assert abs(float(geo_lat) - lat) < 0.001

        # Verify Redis online key and TTL ~60s
        assert await redis_client.get(f"rider:online:{rider['id']}") == "1"
        ttl = await redis_client.ttl(f"rider:online:{rider['id']}")
        assert 0 < ttl <= 60

        # Verify Redis pos hash
        pos_hash = await redis_client.hgetall(f"rider:pos:{rider['id']}")
        assert abs(float(pos_hash["lat"]) - lat) < 1e-6
        assert abs(float(pos_hash["lng"]) - lng) < 1e-6
        assert int(pos_hash["updated_at"]) > 0

        # Verify Pub/Sub location_update event
        message = None
        for _ in range(5):
            msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if msg and msg.get("type") == "message":
                message = json.loads(msg["data"])
                break
        assert message is not None, "Did not receive location_update on track:order channel"
        assert message["type"] == "location_update"
        assert message["order_id"] == order_id
        assert message["rider_id"] == rider["id"]
        assert message["lat"] == lat
        assert message["lng"] == lng
        assert isinstance(message["eta_seconds"], int) and message["eta_seconds"] >= 60
        assert isinstance(message["timestamp"], int) and message["timestamp"] > 0
    finally:
        await pubsub.unsubscribe(f"track:order:{order_id}")
        await pubsub.aclose()
        await redis_client.srem(f"rider:active_orders:{rider['id']}", order_id)
