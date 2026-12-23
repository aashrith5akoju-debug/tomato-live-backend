import json
import math
import time

import redis.asyncio as aioredis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Actor, Order

CITY_SPEED_MPS = 6.94  # ~25 km/h
EARTH_RADIUS_METERS = 6_371_000.0
TERMINAL_STATUSES = frozenset({"DELIVERED", "CANCELLED"})


def haversine_meters(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = (
        math.sin(dphi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    )
    return 2.0 * EARTH_RADIUS_METERS * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


def calculate_eta_seconds(
    order_status: str,
    rider_lat: float | None,
    rider_lng: float | None,
    rest_lat: float | None,
    rest_lng: float | None,
    delivery_lat: float | None,
    delivery_lng: float | None,
) -> int | None:
    if order_status in TERMINAL_STATUSES:
        return 0

    has_rider = rider_lat is not None and rider_lng is not None
    has_rest = rest_lat is not None and rest_lng is not None
    has_delivery = delivery_lat is not None and delivery_lng is not None

    if order_status == "PICKED_UP":
        if has_rider and has_delivery:
            dist_m = haversine_meters(rider_lat, rider_lng, delivery_lat, delivery_lng)
            return max(30, int(dist_m / CITY_SPEED_MPS) + 30)
        return None

    if order_status == "READY":
        if has_rider and has_rest:
            total_dist_m = haversine_meters(rider_lat, rider_lng, rest_lat, rest_lng)
            if has_delivery:
                total_dist_m += haversine_meters(rest_lat, rest_lng, delivery_lat, delivery_lng)
            return int(total_dist_m / CITY_SPEED_MPS) + 120
        if has_rest and has_delivery:
            dist_m = haversine_meters(rest_lat, rest_lng, delivery_lat, delivery_lng)
            return int(dist_m / CITY_SPEED_MPS) + 300
        return 300 if not has_rider else 120

    if order_status in ("PLACED", "ACCEPTED"):
        if has_rest and has_delivery:
            dist_m = haversine_meters(rest_lat, rest_lng, delivery_lat, delivery_lng)
            return int(dist_m / CITY_SPEED_MPS) + 600
        return 600

    return None


async def get_rider_position(
    redis_client: aioredis.Redis,
    rider_id: str | None,
) -> tuple[float | None, float | None]:
    if not rider_id:
        return None, None
    pos = await redis_client.hgetall(f"rider:pos:{rider_id}")
    if not pos or "lat" not in pos or "lng" not in pos:
        return None, None
    try:
        return float(pos["lat"]), float(pos["lng"])
    except (TypeError, ValueError):
        return None, None


async def get_restaurant_coords(
    db: AsyncSession,
    restaurant_id: str,
) -> tuple[float | None, float | None]:
    restaurant = (
        await db.execute(select(Actor).where(Actor.id == restaurant_id))
    ).scalar_one_or_none()
    if restaurant is None:
        return None, None
    return restaurant.lat, restaurant.lng


async def publish_status_update(
    redis_client: aioredis.Redis,
    db: AsyncSession,
    order: Order,
) -> None:
    rider_lat, rider_lng = await get_rider_position(redis_client, order.rider_id)
    rest_lat, rest_lng = await get_restaurant_coords(db, order.restaurant_id)
    eta_seconds = calculate_eta_seconds(
        order_status=order.status,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rest_lat=rest_lat,
        rest_lng=rest_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
    )
    event = {
        "type": "status_update",
        "order_id": order.id,
        "status": order.status,
        "rider_id": order.rider_id,
        "eta_seconds": eta_seconds,
        "timestamp": int(time.time()),
    }
    await redis_client.publish(f"track:order:{order.id}", json.dumps(event))
