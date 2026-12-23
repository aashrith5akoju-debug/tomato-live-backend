import asyncio
import json
import time
from collections.abc import AsyncIterator

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import AuthenticatedActor, get_current_actor
from app.database import get_db, get_redis
from app.errors import AppError
from app.eta import (
    TERMINAL_STATUSES,
    calculate_eta_seconds,
    get_restaurant_coords,
    get_rider_position,
)
from app.models import Order

router = APIRouter(prefix="/api/orders", tags=["tracking"])

KEEPALIVE_INTERVAL_SECONDS = 15.0


def _authorize_order_tracking(actor: AuthenticatedActor, order: Order) -> None:
    if actor.role == "admin":
        return
    if actor.role == "customer" and order.customer_id == actor.id:
        return
    if actor.role == "restaurant" and order.restaurant_id == actor.id:
        return
    if actor.role == "rider" and order.rider_id == actor.id:
        return
    raise AppError(
        status_code=403,
        code="FORBIDDEN",
        message="You are not authorized to track this order",
    )


def _format_sse(event_type: str, data: dict) -> str:
    return f"event: {event_type}\ndata: {json.dumps(data)}\n\n"


@router.get("/{order_id}/track")
async def track_order(
    order_id: str,
    actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> StreamingResponse:
    order = (
        await db.execute(select(Order).where(Order.id == order_id))
    ).scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=404,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' not found",
        )

    _authorize_order_tracking(actor, order)

    rest_lat, rest_lng = await get_restaurant_coords(db, order.restaurant_id)
    rider_lat, rider_lng = await get_rider_position(redis_client, order.rider_id)
    eta_seconds = calculate_eta_seconds(
        order_status=order.status,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rest_lat=rest_lat,
        rest_lng=rest_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
    )
    rider_location = (
        {"lat": rider_lat, "lng": rider_lng}
        if rider_lat is not None and rider_lng is not None
        else None
    )
    snapshot = {
        "type": "snapshot",
        "order_id": order.id,
        "status": order.status,
        "rider_id": order.rider_id,
        "rider_location": rider_location,
        "eta_seconds": eta_seconds,
        "timestamp": int(time.time()),
    }

    channel = f"track:order:{order_id}"

    async def event_stream() -> AsyncIterator[str]:
        pubsub = redis_client.pubsub()
        await pubsub.subscribe(channel)
        try:
            yield _format_sse("snapshot", snapshot)
            if order.status in TERMINAL_STATUSES:
                return

            last_emit = time.monotonic()
            while True:
                try:
                    msg = await pubsub.get_message(
                        ignore_subscribe_messages=True,
                        timeout=1.0,
                    )
                except asyncio.CancelledError:
                    break

                if msg is not None and msg.get("type") == "message":
                    raw_data = msg.get("data")
                    try:
                        payload = json.loads(raw_data) if isinstance(raw_data, str) else raw_data
                    except (TypeError, json.JSONDecodeError):
                        payload = {"type": "message", "data": str(raw_data)}

                    event_type = str(payload.get("type") or "message") if isinstance(payload, dict) else "message"
                    yield _format_sse(event_type, payload)
                    last_emit = time.monotonic()

                    if (
                        isinstance(payload, dict)
                        and payload.get("type") == "status_update"
                        and payload.get("status") in TERMINAL_STATUSES
                    ):
                        break
                elif time.monotonic() - last_emit >= KEEPALIVE_INTERVAL_SECONDS:
                    yield ": keepalive\n\n"
                    last_emit = time.monotonic()
        finally:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
