import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator

import httpx
import jwt
import pytest
import redis.asyncio as aioredis
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from app.config import settings
from app.models import Actor, Order, OrderEvent

BASE_URL = os.getenv("TEST_BASE_URL", "http://127.0.0.1:8000")


def _assert_unified_error(body: dict, expected_code: str | None = None) -> dict:
    assert "error" in body, f"Missing 'error' key in response: {body}"
    err = body["error"]
    assert isinstance(err, dict)
    assert isinstance(err.get("code"), str) and err["code"]
    assert isinstance(err.get("message"), str) and err["message"]
    assert "details" in err
    assert err["details"] is None or isinstance(err["details"], dict)
    if expected_code is not None:
        assert err["code"] == expected_code, (
            f"Expected error code '{expected_code}', got '{err['code']}'"
        )
    return err


def _auth_header(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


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
    riders: int = 1,
    restaurants: int = 1,
    customers: int = 1,
    rider_capacity: int | None = None,
) -> dict:
    payload: dict = {
        "riders": riders,
        "restaurants": restaurants,
        "customers": customers,
        "near": {"lat": 12.9716, "lng": 77.5946},
    }
    if rider_capacity is not None:
        payload["rider_capacity"] = rider_capacity
    resp = await client.post("/api/eval/actors", json=payload)
    assert resp.status_code == 200, resp.text
    return resp.json()


async def test_openapi_docs_served(client: httpx.AsyncClient) -> None:
    resp = await client.get("/docs")
    assert resp.status_code == 200
    assert "swagger" in resp.text.lower() or "openapi" in resp.text.lower()


async def test_eval_actors_shape_and_jwt_generation(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
) -> None:
    data = await _seed_actors(client, riders=2, restaurants=1, customers=2)

    assert set(data.keys()) == {"riders", "restaurants", "customers"}
    assert len(data["riders"]) == 2
    assert len(data["restaurants"]) == 1
    assert len(data["customers"]) == 2

    for rider in data["riders"]:
        assert set(rider.keys()) == {"id", "token", "capacity"}
        assert rider["capacity"] == 2
        claims = jwt.decode(
            rider["token"],
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
        )
        assert claims["sub"] == rider["id"]
        assert claims["role"] == "rider"
        db_actor = (
            await db_session.execute(select(Actor).where(Actor.id == rider["id"]))
        ).scalar_one()
        assert db_actor.role == "rider"
        assert db_actor.capacity == 2
        assert db_actor.active_orders == 0
        assert db_actor.lat is not None and db_actor.lng is not None

    for restaurant in data["restaurants"]:
        assert set(restaurant.keys()) == {"id", "token"}
        claims = jwt.decode(
            restaurant["token"],
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
        )
        assert claims["sub"] == restaurant["id"]
        assert claims["role"] == "restaurant"
        db_actor = (
            await db_session.execute(select(Actor).where(Actor.id == restaurant["id"]))
        ).scalar_one()
        assert db_actor.lat is not None and db_actor.lng is not None

    for customer in data["customers"]:
        assert set(customer.keys()) == {"id", "token"}
        claims = jwt.decode(
            customer["token"],
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
        )
        assert claims["sub"] == customer["id"]
        assert claims["role"] == "customer"


async def test_auth_and_missing_idempotency_key_errors(client: httpx.AsyncClient) -> None:
    # Missing Authorization header -> 401 unified error
    resp = await client.get("/api/orders/does-not-exist")
    assert resp.status_code == 401
    _assert_unified_error(resp.json(), "UNAUTHORIZED")

    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    customer = actors["customers"][0]
    rider = actors["riders"][0]
    restaurant = actors["restaurants"][0]

    # Wrong role creating order -> 403 unified error
    resp = await client.post(
        "/api/orders",
        headers={**_auth_header(rider["token"]), "Idempotency-Key": str(uuid.uuid4())},
        json={"restaurant_id": restaurant["id"], "items": [{"name": "Pasta", "price": 12.5}]},
    )
    assert resp.status_code == 403
    _assert_unified_error(resp.json(), "FORBIDDEN")

    # Missing Idempotency-Key -> 400 MISSING_IDEMPOTENCY_KEY
    resp = await client.post(
        "/api/orders",
        headers=_auth_header(customer["token"]),
        json={"restaurant_id": restaurant["id"], "items": [{"name": "Pasta", "price": 12.5}]},
    )
    assert resp.status_code == 400
    _assert_unified_error(resp.json(), "MISSING_IDEMPOTENCY_KEY")

    # Unknown order -> 404 unified error
    resp = await client.get("/api/orders/nonexistent-id", headers=_auth_header(customer["token"]))
    assert resp.status_code == 404
    _assert_unified_error(resp.json(), "ORDER_NOT_FOUND")


async def test_order_idempotency(client: httpx.AsyncClient) -> None:
    actors = await _seed_actors(client, riders=0, restaurants=1, customers=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]

    idem_key = f"idem-{uuid.uuid4()}"
    body = {
        "restaurant_id": restaurant["id"],
        "items": [{"name": "Margherita Pizza", "price": 15.0, "quantity": 2}],
        "delivery_location": {"lat": 12.975, "lng": 77.601},
    }
    headers = {**_auth_header(customer["token"]), "Idempotency-Key": idem_key}

    first = await client.post("/api/orders", headers=headers, json=body)
    assert first.status_code == 201, first.text
    first_data = first.json()
    assert first_data["status"] == "PLACED"
    assert first_data["total"] == 30.0
    assert first_data["customer_id"] == customer["id"]
    assert first_data["restaurant_id"] == restaurant["id"]
    assert first_data["rider_id"] is None
    assert "created_at" in first_data

    # Duplicate key + identical payload (different key order) -> identical order ID
    reordered_body = {
        "delivery_location": {"lng": 77.601, "lat": 12.975},
        "items": [{"quantity": 2, "price": 15.0, "name": "Margherita Pizza"}],
        "restaurant_id": restaurant["id"],
    }
    second = await client.post("/api/orders", headers=headers, json=reordered_body)
    assert second.status_code == 201, second.text
    assert second.json()["id"] == first_data["id"]

    # Duplicate key + different payload -> 409 IDEMPOTENCY_CONFLICT
    different_body = {**body, "total": 99.0}
    conflict = await client.post("/api/orders", headers=headers, json=different_body)
    assert conflict.status_code == 409, conflict.text
    _assert_unified_error(conflict.json(), "IDEMPOTENCY_CONFLICT")


async def test_legal_transitions_events_and_redis_queue(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
    redis_client: aioredis.Redis,
) -> None:
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    rider = actors["riders"][0]

    create_resp = await client.post(
        "/api/orders",
        headers={**_auth_header(customer["token"]), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "Biryani", "price": 18.0}],
            "total": 18.0,
        },
    )
    assert create_resp.status_code == 201, create_resp.text
    order_id = create_resp.json()["id"]

    # Mark order paid so Step 1 state-machine transition PLACED -> ACCEPTED can execute.
    await db_session.execute(
        update(Order).where(Order.id == order_id).values(payment_status="PAID")
    )
    await db_session.commit()

    # PLACED -> ACCEPTED (restaurant)
    r = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(restaurant["token"]),
        json={"status": "ACCEPTED", "reason": "Kitchen confirmed"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "ACCEPTED"

    # ACCEPTED -> READY (restaurant) -> should push order_id to Redis dispatch:queue
    # (worker may immediately BRPOP it and track retries/pending offer while no riders are online).
    r = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(restaurant["token"]),
        json={"status": "READY", "reason": "Packed"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "READY"

    was_enqueued = False
    deadline = time.time() + 2.0
    while time.time() < deadline:
        queue_items = await redis_client.lrange("dispatch:queue", 0, -1)
        if (
            order_id in queue_items
            or await redis_client.exists(f"dispatch:retries:{order_id}")
            or await redis_client.exists(f"order:pending_offer:{order_id}")
        ):
            was_enqueued = True
            break
        await asyncio.sleep(0.05)
    assert was_enqueued, f"Order {order_id} was not enqueued to dispatch:queue"
    await redis_client.lrem("dispatch:queue", 0, order_id)

    # Assign rider so Step 1 state-machine check for PICKED_UP/DELIVERED can proceed.
    await db_session.execute(
        update(Order).where(Order.id == order_id).values(rider_id=rider["id"])
    )
    await db_session.commit()

    # READY -> PICKED_UP (rider)
    r = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(rider["token"]),
        json={"status": "PICKED_UP"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "PICKED_UP"
    assert r.json()["rider_id"] == rider["id"]

    # PICKED_UP -> DELIVERED (rider)
    r = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(rider["token"]),
        json={"status": "DELIVERED", "reason": "Handed to customer"},
    )
    assert r.status_code == 200, r.text
    assert r.json()["status"] == "DELIVERED"

    # GET /api/orders/{order_id}
    get_resp = await client.get(
        f"/api/orders/{order_id}",
        headers=_auth_header(customer["token"]),
    )
    assert get_resp.status_code == 200, get_resp.text
    fetched = get_resp.json()
    for field in ("id", "status", "total", "restaurant_id", "customer_id", "rider_id", "created_at"):
        assert field in fetched
    assert fetched["status"] == "DELIVERED"

    # Verify append-only order_events audit log
    result = await db_session.execute(
        select(OrderEvent)
        .where(OrderEvent.order_id == order_id)
        .order_by(OrderEvent.id.asc())
    )
    events = result.scalars().all()
    transitions = [(e.from_status, e.to_status) for e in events]
    assert transitions == [
        (None, "PLACED"),
        ("PLACED", "ACCEPTED"),
        ("ACCEPTED", "READY"),
        ("READY", "PICKED_UP"),
        ("PICKED_UP", "DELIVERED"),
    ]


async def test_illegal_transitions_return_409_unified_error(
    client: httpx.AsyncClient,
    db_session: AsyncSession,
) -> None:
    actors = await _seed_actors(client, riders=1, restaurants=1, customers=1)
    customer = actors["customers"][0]
    restaurant = actors["restaurants"][0]
    rider = actors["riders"][0]

    create_resp = await client.post(
        "/api/orders",
        headers={**_auth_header(customer["token"]), "Idempotency-Key": str(uuid.uuid4())},
        json={
            "restaurant_id": restaurant["id"],
            "items": [{"name": "Dosa", "price": 9.0}],
            "total": 9.0,
        },
    )
    assert create_resp.status_code == 201, create_resp.text
    order_id = create_resp.json()["id"]

    # Illegal jump: PLACED -> DELIVERED
    r = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(rider["token"]),
        json={"status": "DELIVERED"},
    )
    assert r.status_code == 409, r.text
    _assert_unified_error(r.json(), "INVALID_STATE_TRANSITION")

    # Mark order paid so legal walk PLACED -> ACCEPTED can execute.
    await db_session.execute(
        update(Order).where(Order.id == order_id).values(payment_status="PAID")
    )
    await db_session.commit()

    # Walk legally to DELIVERED
    for token, target in [
        (restaurant["token"], "ACCEPTED"),
        (restaurant["token"], "READY"),
    ]:
        step = await client.post(
            f"/api/orders/{order_id}/status",
            headers=_auth_header(token),
            json={"status": target},
        )
        assert step.status_code == 200, step.text

    await db_session.execute(
        update(Order).where(Order.id == order_id).values(rider_id=rider["id"])
    )
    await db_session.commit()

    for token, target in [
        (rider["token"], "PICKED_UP"),
        (rider["token"], "DELIVERED"),
    ]:
        step = await client.post(
            f"/api/orders/{order_id}/status",
            headers=_auth_header(token),
            json={"status": target},
        )
        assert step.status_code == 200, step.text

    # Illegal transition out of terminal state: DELIVERED -> CANCELLED
    r = await client.post(
        f"/api/orders/{order_id}/status",
        headers=_auth_header(customer["token"]),
        json={"status": "CANCELLED"},
    )
    assert r.status_code == 409, r.text
    _assert_unified_error(r.json(), "INVALID_STATE_TRANSITION")
