import json
import time
from datetime import datetime, timezone

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends
from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import AuthenticatedActor, require_role
from app.database import get_db, get_redis
from app.dispatch_lua import (
    EXPIRED_MARKER_TTL_SECONDS,
    atomic_accept_offer,
    atomic_rollback_accept,
)
from app.errors import AppError
from app.eta import calculate_eta_seconds
from app.models import Actor, Order, OrderEvent
from app.schemas import RiderLocationRequest, RiderLocationResponse

router = APIRouter(prefix="/api/riders", tags=["riders"])

RIDERS_GEO_KEY = "riders:geo"
ONLINE_TTL_SECONDS = 60


def _assert_rider_access(actor: AuthenticatedActor, rider_id: str) -> None:
    if actor.role == "rider" and actor.id != rider_id:
        raise AppError(
            status_code=403,
            code="FORBIDDEN",
            message="Riders can only access their own resources",
        )


async def _ensure_rider_meta(
    db: AsyncSession,
    redis_client: aioredis.Redis,
    rider_id: str,
) -> None:
    meta_key = f"rider:meta:{rider_id}"
    if await redis_client.hexists(meta_key, "capacity"):
        return
    actor = (
        await db.execute(select(Actor).where(Actor.id == rider_id))
    ).scalar_one_or_none()
    capacity = actor.capacity if actor is not None and actor.capacity is not None else 2
    active_orders = actor.active_orders if actor is not None and actor.active_orders is not None else 0
    await redis_client.hsetnx(meta_key, "capacity", str(capacity))
    await redis_client.hsetnx(meta_key, "active_orders", str(active_orders))


@router.post("/{rider_id}/location", response_model=RiderLocationResponse)
async def update_rider_location(
    rider_id: str,
    payload: RiderLocationRequest,
    actor: AuthenticatedActor = Depends(require_role("rider", "admin")),
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> RiderLocationResponse:
    _assert_rider_access(actor, rider_id)

    unix_ts = int(time.time())
    lat = payload.lat
    lng = payload.lng

    async with redis_client.pipeline(transaction=True) as pipe:
        pipe.geoadd(RIDERS_GEO_KEY, (lng, lat, rider_id))
        pipe.set(f"rider:online:{rider_id}", "1", ex=ONLINE_TTL_SECONDS)
        pipe.hset(
            f"rider:pos:{rider_id}",
            mapping={"lat": str(lat), "lng": str(lng), "updated_at": str(unix_ts)},
        )
        pipe.smembers(f"rider:active_orders:{rider_id}")
        results = await pipe.execute()

    redis_order_ids: set[str] = set(results[3] or ())

    db_orders = (
        await db.execute(
            select(Order).where(
                Order.rider_id == rider_id,
                Order.status.in_(("READY", "PICKED_UP")),
            )
        )
    ).scalars().all()
    orders_by_id: dict[str, Order] = {o.id: o for o in db_orders}

    missing_ids = redis_order_ids - orders_by_id.keys()
    if missing_ids:
        extra_orders = (
            await db.execute(select(Order).where(Order.id.in_(missing_ids)))
        ).scalars().all()
        for order in extra_orders:
            orders_by_id[order.id] = order

    all_active_ids = redis_order_ids | orders_by_id.keys()
    if all_active_ids:
        restaurant_ids = {
            o.restaurant_id for o in orders_by_id.values() if o.status == "READY"
        }
        restaurants_by_id: dict[str, Actor] = {}
        if restaurant_ids:
            restaurants = (
                await db.execute(select(Actor).where(Actor.id.in_(restaurant_ids)))
            ).scalars().all()
            restaurants_by_id = {r.id: r for r in restaurants}

        for order_id in all_active_ids:
            order = orders_by_id.get(order_id)
            eta_seconds: int | None = None
            if order is not None:
                restaurant = restaurants_by_id.get(order.restaurant_id)
                rest_lat = restaurant.lat if restaurant is not None else None
                rest_lng = restaurant.lng if restaurant is not None else None
                eta_seconds = calculate_eta_seconds(
                    order_status=order.status,
                    rider_lat=lat,
                    rider_lng=lng,
                    rest_lat=rest_lat,
                    rest_lng=rest_lng,
                    delivery_lat=order.delivery_lat,
                    delivery_lng=order.delivery_lng,
                )

            event = {
                "type": "location_update",
                "order_id": order_id,
                "rider_id": rider_id,
                "lat": lat,
                "lng": lng,
                "eta_seconds": eta_seconds,
                "timestamp": unix_ts,
            }
            await redis_client.publish(f"track:order:{order_id}", json.dumps(event))

    return RiderLocationResponse(
        rider_id=rider_id,
        lat=lat,
        lng=lng,
        online_ttl=ONLINE_TTL_SECONDS,
    )


@router.get("/{rider_id}/offers")
async def list_rider_offers(
    rider_id: str,
    actor: AuthenticatedActor = Depends(require_role("rider", "admin")),
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> dict[str, list[dict[str, str]]]:
    _assert_rider_access(actor, rider_id)

    now = time.time()
    offers_set_key = f"rider:offers:{rider_id}"
    offer_ids = await redis_client.smembers(offers_set_key)
    active_offers: list[dict[str, str]] = []
    stale_offer_ids: list[str] = []

    offer_payloads: list[tuple[str, str]] = []
    for offer_id in sorted(offer_ids):
        offer = await redis_client.hgetall(f"offer:{offer_id}")
        if not offer or offer.get("rider_id") != rider_id:
            stale_offer_ids.append(offer_id)
            continue

        expires_at = float(offer.get("expires_at", 0))
        order_id = offer.get("order_id")
        if not order_id or now > expires_at:
            stale_offer_ids.append(offer_id)
            if now > expires_at:
                await redis_client.set(
                    f"offer:expired:{offer_id}", rider_id, ex=EXPIRED_MARKER_TTL_SECONDS
                )
            continue

        if await redis_client.exists(f"order:assigned:{order_id}"):
            stale_offer_ids.append(offer_id)
            continue

        offer_payloads.append((offer_id, order_id))

    if offer_payloads:
        order_ids = [oid for _, oid in offer_payloads]
        rows = (
            await db.execute(select(Order).where(Order.id.in_(order_ids)))
        ).scalars().all()
        orders_by_id = {o.id: o for o in rows}
        for offer_id, order_id in offer_payloads:
            order = orders_by_id.get(order_id)
            if order is not None and order.status == "READY" and order.rider_id is None:
                active_offers.append({"offer_id": offer_id, "order_id": order_id})
            else:
                stale_offer_ids.append(offer_id)

    if stale_offer_ids:
        await redis_client.srem(offers_set_key, *stale_offer_ids)

    return {"offers": active_offers}


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    actor: AuthenticatedActor = Depends(require_role("rider", "admin")),
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> dict[str, str]:
    _assert_rider_access(actor, rider_id)
    await _ensure_rider_meta(db, redis_client, rider_id)

    now = time.time()
    code, order_id = await atomic_accept_offer(
        redis_client,
        offer_id=offer_id,
        rider_id=rider_id,
        now=now,
    )

    if code == -1:
        raise AppError(
            status_code=404,
            code="OFFER_NOT_FOUND",
            message=f"Offer '{offer_id}' not found",
        )
    if code == -2:
        raise AppError(
            status_code=409,
            code="OFFER_EXPIRED",
            message=f"Offer '{offer_id}' has expired",
        )
    if code == -3:
        raise AppError(
            status_code=409,
            code="ORDER_ALREADY_ASSIGNED",
            message="Order has already been assigned to another rider",
        )
    if code == -4:
        raise AppError(
            status_code=409,
            code="RIDER_CAPACITY_EXCEEDED",
            message="Rider has reached maximum active order capacity",
        )

    assert order_id is not None
    now_dt = datetime.now(timezone.utc)

    update_result = await db.execute(
        update(Order)
        .where(
            Order.id == order_id,
            Order.rider_id.is_(None),
            Order.status == "READY",
        )
        .values(rider_id=rider_id, updated_at=now_dt)
    )
    if update_result.rowcount == 0:
        await db.rollback()
        await atomic_rollback_accept(redis_client, order_id=order_id, rider_id=rider_id)
        raise AppError(
            status_code=409,
            code="ORDER_ALREADY_ASSIGNED",
            message="Order is no longer available for assignment",
        )

    await db.execute(
        update(Actor)
        .where(Actor.id == rider_id)
        .values(active_orders=Actor.active_orders + 1)
    )
    db.add(
        OrderEvent(
            order_id=order_id,
            from_status="READY",
            to_status="READY",
            actor_id=actor.id,
            reason="rider_assigned",
            created_at=now_dt,
        )
    )
    await db.commit()

    await redis_client.publish(
        f"track:order:{order_id}",
        json.dumps(
            {
                "type": "rider_assigned",
                "order_id": order_id,
                "rider_id": rider_id,
            }
        ),
    )

    return {
        "offer_id": offer_id,
        "order_id": order_id,
        "rider_id": rider_id,
        "status": "ASSIGNED",
    }
