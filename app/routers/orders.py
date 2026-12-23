import hashlib
import json
import uuid
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import JSONResponse
from sqlalchemy import func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import AuthenticatedActor, get_current_actor, require_role
from app.database import get_db, get_redis
from app.dispatch_lua import atomic_release_rider_capacity
from app.errors import AppError
from app.eta import publish_status_update
from app.models import Actor, IdempotencyRecord, Order, OrderEvent
from app.schemas import OrderCreateRequest, OrderResponse, OrderStatusUpdateRequest

router = APIRouter(prefix="/api/orders", tags=["orders"])

DISPATCH_QUEUE_KEY = "dispatch:queue"
DEFAULT_DELIVERY_LAT = 12.9716
DEFAULT_DELIVERY_LNG = 77.5946

LEGAL_TRANSITIONS: dict[tuple[str, str], frozenset[str]] = {
    ("PLACED", "ACCEPTED"): frozenset({"restaurant", "admin"}),
    ("PLACED", "CANCELLED"): frozenset({"customer", "restaurant", "admin"}),
    ("ACCEPTED", "READY"): frozenset({"restaurant", "admin"}),
    ("ACCEPTED", "CANCELLED"): frozenset({"restaurant", "admin"}),
    ("READY", "PICKED_UP"): frozenset({"rider", "admin"}),
    ("READY", "CANCELLED"): frozenset({"admin"}),
    ("PICKED_UP", "DELIVERED"): frozenset({"rider", "admin"}),
}


def _canonical_request_hash(raw_body: Any) -> str:
    canonical = json.dumps(raw_body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _calculate_total(items: list[Any]) -> float:
    total = 0.0
    for item in items:
        if isinstance(item, dict):
            if "price" in item:
                price = float(item.get("price") or 0.0)
                qty = float(item.get("quantity", item.get("qty", 1)) or 1.0)
                total += price * qty
            elif "amount" in item:
                total += float(item.get("amount") or 0.0)
    return round(total, 2)


def _idempotency_lookup_key(actor_id: str, idem_key: str) -> str:
    return f"{actor_id}:{idem_key}"


async def _resolve_existing_idempotency(
    db: AsyncSession,
    composite_key: str,
    actor_id: str,
    request_hash: str,
) -> JSONResponse | None:
    result = await db.execute(
        select(IdempotencyRecord).where(
            IdempotencyRecord.key == composite_key,
            IdempotencyRecord.actor_id == actor_id,
        )
    )
    existing = result.scalar_one_or_none()
    if existing is None:
        return None
    if existing.request_hash != request_hash:
        raise AppError(
            status_code=409,
            code="IDEMPOTENCY_CONFLICT",
            message="Idempotency-Key was already used with a different request payload",
        )
    return JSONResponse(
        status_code=existing.status_code,
        content=existing.response_body,
    )


@router.post("", response_model=OrderResponse, status_code=201)
async def create_order(
    request: Request,
    payload: OrderCreateRequest,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: AuthenticatedActor = Depends(require_role("customer", "admin")),
    db: AsyncSession = Depends(get_db),
) -> JSONResponse:
    if not idempotency_key or not idempotency_key.strip():
        raise AppError(
            status_code=400,
            code="MISSING_IDEMPOTENCY_KEY",
            message="Idempotency-Key header is required",
        )

    idem_key = idempotency_key.strip()
    composite_key = _idempotency_lookup_key(actor.id, idem_key)
    raw_body = await request.json()
    request_hash = _canonical_request_hash(raw_body)

    cached = await _resolve_existing_idempotency(db, composite_key, actor.id, request_hash)
    if cached is not None:
        return cached

    now = datetime.now(timezone.utc)
    order_id = str(uuid.uuid4())
    total = payload.total if payload.total is not None else _calculate_total(payload.items)
    delivery_lat = (
        payload.delivery_location.lat
        if payload.delivery_location is not None
        else DEFAULT_DELIVERY_LAT
    )
    delivery_lng = (
        payload.delivery_location.lng
        if payload.delivery_location is not None
        else DEFAULT_DELIVERY_LNG
    )

    order = Order(
        id=order_id,
        customer_id=actor.id,
        restaurant_id=payload.restaurant_id,
        rider_id=None,
        status="PLACED",
        payment_status="PENDING",
        total=round(float(total), 2),
        items=payload.items,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
        created_at=now,
        updated_at=now,
    )
    event = OrderEvent(
        order_id=order_id,
        from_status=None,
        to_status="PLACED",
        actor_id=actor.id,
        reason="Order placed",
        created_at=now,
    )

    response_body = OrderResponse.model_validate(order).model_dump(mode="json")
    record = IdempotencyRecord(
        key=composite_key,
        actor_id=actor.id,
        request_hash=request_hash,
        status_code=201,
        response_body=response_body,
        created_at=now,
    )

    try:
        db.add(order)
        await db.flush()
        db.add(event)
        db.add(record)
        await db.commit()
    except IntegrityError:
        await db.rollback()
        cached_after_race = await _resolve_existing_idempotency(
            db, composite_key, actor.id, request_hash
        )
        if cached_after_race is not None:
            return cached_after_race
        raise

    return JSONResponse(status_code=201, content=response_body)


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: str,
    _actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=404,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' not found",
        )
    return OrderResponse.model_validate(order)


@router.post("/{order_id}/status", response_model=OrderResponse)
async def update_order_status(
    order_id: str,
    payload: OrderStatusUpdateRequest,
    actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> OrderResponse:
    result = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=404,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' not found",
        )

    from_status = order.status
    to_status = payload.status
    allowed_roles = LEGAL_TRANSITIONS.get((from_status, to_status))

    if allowed_roles is None:
        raise AppError(
            status_code=409,
            code="INVALID_STATE_TRANSITION",
            message=f"Cannot transition order from '{from_status}' to '{to_status}'",
            details={"from_status": from_status, "to_status": to_status},
        )

    if actor.role not in allowed_roles:
        raise AppError(
            status_code=403,
            code="FORBIDDEN",
            message=f"Role '{actor.role}' cannot transition order from '{from_status}' to '{to_status}'",
            details={
                "role": actor.role,
                "allowed_roles": sorted(allowed_roles),
                "from_status": from_status,
                "to_status": to_status,
            },
        )

    if from_status == "PLACED" and to_status == "ACCEPTED" and order.payment_status != "PAID":
        raise AppError(
            status_code=409,
            code="PAYMENT_REQUIRED",
            message="Order payment must be completed before acceptance",
            details={"payment_status": order.payment_status},
        )

    if actor.role == "rider" and to_status in ("PICKED_UP", "DELIVERED"):
        if order.rider_id != actor.id:
            raise AppError(
                status_code=403,
                code="FORBIDDEN",
                message="Only the assigned rider can update this order",
                details={"rider_id": order.rider_id, "actor_id": actor.id},
            )

    now = datetime.now(timezone.utc)
    order.status = to_status
    order.updated_at = now
    assigned_rider_id = order.rider_id

    if to_status in ("DELIVERED", "CANCELLED") and assigned_rider_id is not None:
        await db.execute(
            update(Actor)
            .where(Actor.id == assigned_rider_id)
            .values(active_orders=func.greatest(Actor.active_orders - 1, 0))
        )

    db.add(
        OrderEvent(
            order_id=order.id,
            from_status=from_status,
            to_status=to_status,
            actor_id=actor.id,
            reason=payload.reason,
            created_at=now,
        )
    )
    await db.commit()
    await db.refresh(order)

    if to_status == "READY":
        await redis_client.lpush(DISPATCH_QUEUE_KEY, order.id)
    if to_status == "PICKED_UP" and assigned_rider_id:
        await redis_client.sadd(f"rider:active_orders:{assigned_rider_id}", order.id)
    elif to_status in ("DELIVERED", "CANCELLED") and assigned_rider_id:
        await atomic_release_rider_capacity(
            redis_client,
            rider_id=assigned_rider_id,
            order_id=order.id,
        )

    await publish_status_update(redis_client, db, order)

    return OrderResponse.model_validate(order)
