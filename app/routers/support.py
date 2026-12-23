import json
import logging
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import AuthenticatedActor, get_current_actor
from app.config import settings
from app.database import get_db, get_redis
from app.errors import AppError
from app.eta import calculate_eta_seconds, get_restaurant_coords, get_rider_position
from app.models import Order, OrderEvent

logger = logging.getLogger("tomato.support")
router = APIRouter(prefix="/api/support", tags=["support"])

RESTAURANT_PREP_DELAY_SECONDS = 15 * 60
NO_RIDER_DELAY_SECONDS = 2 * 60
PICKUP_DELAY_SECONDS = 8 * 60
TRANSIT_DELAY_SECONDS = 25 * 60


class SupportAskRequest(BaseModel):
    order_id: str = Field(..., min_length=1)
    question: str = Field(..., min_length=1)


async def get_order_snapshot(
    order: Order,
    db: AsyncSession,
    redis_client: aioredis.Redis,
) -> dict[str, Any]:
    rest_lat, rest_lng = await get_restaurant_coords(db, order.restaurant_id)
    rider_lat, rider_lng = await get_rider_position(redis_client, order.rider_id)
    rider_online = (
        bool(await redis_client.exists(f"rider:online:{order.rider_id}"))
        if order.rider_id
        else False
    )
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
    return {
        "order_id": order.id,
        "status": order.status,
        "payment_status": order.payment_status,
        "total": order.total,
        "rider_id": order.rider_id,
        "rider_online": rider_online,
        "rider_location": rider_location,
        "eta_seconds": eta_seconds,
        "created_at": order.created_at.isoformat() if order.created_at else None,
        "updated_at": order.updated_at.isoformat() if order.updated_at else None,
    }


def _classify_delay(
    order: Order,
    stage_timestamps: dict[str, datetime],
    dispatch_retries: int,
    now: datetime,
) -> tuple[str, dict[str, int]]:
    def _elapsed(start: datetime | None, end: datetime | None = None) -> int | None:
        if start is None:
            return None
        s = start if start.tzinfo else start.replace(tzinfo=timezone.utc)
        e = (end if end.tzinfo else end.replace(tzinfo=timezone.utc)) if end else now
        return max(0, int((e - s).total_seconds()))

    durations: dict[str, int] = {}
    placed_ts = stage_timestamps.get("PLACED")
    accepted_ts = stage_timestamps.get("ACCEPTED")
    ready_ts = stage_timestamps.get("READY")
    picked_ts = stage_timestamps.get("PICKED_UP")
    delivered_ts = stage_timestamps.get("DELIVERED")
    assigned_ts = stage_timestamps.get("RIDER_ASSIGNED")

    if placed_ts and accepted_ts:
        durations["placed_to_accepted_s"] = _elapsed(placed_ts, accepted_ts) or 0
    if accepted_ts:
        d = _elapsed(accepted_ts, ready_ts)
        if d is not None:
            durations["accepted_to_ready_s"] = d
    if ready_ts:
        d = _elapsed(ready_ts, picked_ts)
        if d is not None:
            durations["ready_to_picked_up_s"] = d
    if picked_ts:
        d = _elapsed(picked_ts, delivered_ts)
        if d is not None:
            durations["picked_up_to_delivered_s"] = d

    if order.status == "CANCELLED":
        return "ORDER_CANCELLED", durations

    if order.status == "PLACED" and order.payment_status != "PAID":
        return "PAYMENT_PENDING", durations

    # Check active stage delays first for accurate current-state triage.
    if order.status == "ACCEPTED":
        wait_s = _elapsed(accepted_ts)
        if wait_s is not None and wait_s > RESTAURANT_PREP_DELAY_SECONDS:
            return "RESTAURANT_PREP_DELAY", durations

    if order.status == "READY":
        ready_wait_s = _elapsed(ready_ts)
        if order.rider_id is None:
            if (ready_wait_s is not None and ready_wait_s > NO_RIDER_DELAY_SECONDS) or dispatch_retries >= 3:
                return "NO_RIDER_AVAILABLE", durations
        else:
            pickup_ref = assigned_ts or ready_ts
            pickup_wait_s = _elapsed(pickup_ref)
            if pickup_wait_s is not None and pickup_wait_s > PICKUP_DELAY_SECONDS:
                return "PICKUP_DELAY", durations

    if order.status == "PICKED_UP":
        transit_s = _elapsed(picked_ts)
        if transit_s is not None and transit_s > TRANSIT_DELAY_SECONDS:
            return "TRANSIT_DELAY", durations

    # Check historical stage delays on completed or progressed orders.
    if durations.get("picked_up_to_delivered_s", 0) > TRANSIT_DELAY_SECONDS:
        return "TRANSIT_DELAY", durations
    if durations.get("ready_to_picked_up_s", 0) > PICKUP_DELAY_SECONDS:
        return "PICKUP_DELAY", durations
    if durations.get("accepted_to_ready_s", 0) > RESTAURANT_PREP_DELAY_SECONDS:
        return "RESTAURANT_PREP_DELAY", durations

    return "NO_DELAY", durations


async def get_order_timeline_and_delay(
    order: Order,
    db: AsyncSession,
    redis_client: aioredis.Redis,
) -> dict[str, Any]:
    events = (
        await db.execute(
            select(OrderEvent)
            .where(OrderEvent.order_id == order.id)
            .order_by(OrderEvent.id.asc())
        )
    ).scalars().all()

    stage_timestamps: dict[str, datetime] = {}
    timeline_events: list[dict[str, Any]] = []
    for event in events:
        if event.to_status not in stage_timestamps and event.created_at is not None:
            stage_timestamps[event.to_status] = event.created_at
        if event.reason == "rider_assigned" and event.created_at is not None:
            stage_timestamps["RIDER_ASSIGNED"] = event.created_at
        timeline_events.append(
            {
                "from_status": event.from_status,
                "to_status": event.to_status,
                "reason": event.reason,
                "timestamp": event.created_at.isoformat() if event.created_at else None,
            }
        )

    retries_raw = await redis_client.get(f"dispatch:retries:{order.id}")
    dispatch_retries = int(retries_raw) if retries_raw else 0
    now = datetime.now(timezone.utc)
    delay_classification, durations = _classify_delay(order, stage_timestamps, dispatch_retries, now)

    return {
        "order_id": order.id,
        "events": timeline_events,
        "stage_timestamps": {k: v.isoformat() for k, v in stage_timestamps.items()},
        "durations_seconds": durations,
        "dispatch_retries": dispatch_retries,
        "delay_classification": delay_classification,
    }


def _synthesize_grounded_answer(
    question: str,
    snapshot: dict[str, Any],
    timeline: dict[str, Any],
) -> str:
    status = snapshot["status"]
    eta = snapshot["eta_seconds"]
    rider_id = snapshot["rider_id"]
    delay = timeline["delay_classification"]
    durations = timeline.get("durations_seconds", {})

    eta_phrase = (
        f"estimated arrival is {eta} seconds (~{max(1, round(eta / 60))} min)"
        if isinstance(eta, int) and eta > 0
        else ("it has already completed" if eta == 0 else "ETA is not currently available")
    )

    if delay == "ORDER_CANCELLED":
        return f"Order {snapshot['order_id']} has been CANCELLED."
    if delay == "PAYMENT_PENDING":
        return (
            f"Order {snapshot['order_id']} is currently in status {status} because payment is still "
            f"{snapshot['payment_status']} (delay classification: {delay})."
        )
    if delay == "RESTAURANT_PREP_DELAY":
        mins = round(durations.get("accepted_to_ready_s", 0) / 60, 1)
        return (
            f"Order {snapshot['order_id']} is currently {status} and is delayed at the restaurant "
            f"({delay}: preparation has taken {mins} min). Current {eta_phrase}."
        )
    if delay == "NO_RIDER_AVAILABLE":
        return (
            f"Order {snapshot['order_id']} is currently {status} with no rider assigned yet "
            f"({delay}; dispatch retries: {timeline['dispatch_retries']}). Current {eta_phrase}."
        )
    if delay == "PICKUP_DELAY":
        mins = round(durations.get("ready_to_picked_up_s", 0) / 60, 1)
        return (
            f"Order {snapshot['order_id']} is currently {status} with rider {rider_id} assigned, "
            f"experiencing a pickup delay ({delay}: {mins} min waiting for pickup). Current {eta_phrase}."
        )
    if delay == "TRANSIT_DELAY":
        mins = round(durations.get("picked_up_to_delivered_s", 0) / 60, 1)
        return (
            f"Order {snapshot['order_id']} is currently {status} with rider {rider_id} and is experiencing "
            f"a transit delay ({delay}: {mins} min in transit). Current {eta_phrase}."
        )

    rider_note = f" Assigned rider: {rider_id}." if rider_id else " No rider is assigned yet."
    if status == "DELIVERED":
        return f"Order {snapshot['order_id']} is DELIVERED.{rider_note} Delay status: {delay}."
    return (
        f"Order {snapshot['order_id']} is currently {status} (payment: {snapshot['payment_status']})."
        f"{rider_note} Current {eta_phrase}. Delay status: {delay}."
    )


async def _ask_gemini_with_tools(
    question: str,
    snapshot: dict[str, Any],
    timeline: dict[str, Any],
) -> str | None:
    if not settings.gemini_api_key:
        return None
    try:
        from google import genai
        from google.genai import types

        client = genai.Client(api_key=settings.gemini_api_key)
        tools = types.Tool(
            function_declarations=[
                types.FunctionDeclaration(
                    name="get_order_snapshot",
                    description="Fetch the exact live snapshot of an order from Postgres and Redis.",
                    parameters=types.Schema(
                        type=types.Type.OBJECT,
                        properties={"order_id": types.Schema(type=types.Type.STRING)},
                        required=["order_id"],
                    ),
                ),
                types.FunctionDeclaration(
                    name="get_order_timeline_and_delay",
                    description="Fetch the order event timeline, stage durations, and ops delay classification.",
                    parameters=types.Schema(
                        type=types.Type.OBJECT,
                        properties={"order_id": types.Schema(type=types.Type.STRING)},
                        required=["order_id"],
                    ),
                ),
            ]
        )
        config = types.GenerateContentConfig(
            temperature=0.0,
            tools=[tools],
            system_instruction=(
                "You are Tomato Live support. Answer strictly using the outputs of "
                "get_order_snapshot and get_order_timeline_and_delay. Never invent statuses, "
                "rider IDs, timestamps, or ETAs."
            ),
        )
        contents: list[Any] = [
            types.Content(
                role="user",
                parts=[
                    types.Part.from_text(
                        text=f"Order ID: {snapshot['order_id']}\nCustomer question: {question}"
                    )
                ],
            )
        ]

        tool_results = {
            "get_order_snapshot": snapshot,
            "get_order_timeline_and_delay": timeline,
        }

        for _ in range(3):
            response = await client.aio.models.generate_content(
                model=settings.gemini_model,
                contents=contents,
                config=config,
            )
            function_calls = response.function_calls or []
            if not function_calls:
                if response.text:
                    return response.text.strip()
                return None

            contents.append(response.candidates[0].content)
            response_parts = [
                types.Part.from_function_response(
                    name=fc.name,
                    response=tool_results.get(fc.name, {"error": "unknown_tool"}),
                )
                for fc in function_calls
            ]
            contents.append(types.Content(role="user", parts=response_parts))
    except Exception:
        logger.exception("Gemini support synthesis failed; using deterministic grounded fallback")
    return None


@router.post("/ask")
async def support_ask(
    payload: SupportAskRequest,
    actor: AuthenticatedActor = Depends(get_current_actor),
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> dict[str, Any]:
    order = (
        await db.execute(select(Order).where(Order.id == payload.order_id))
    ).scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=404,
            code="ORDER_NOT_FOUND",
            message=f"Order '{payload.order_id}' not found",
        )

    if actor.role == "customer" and order.customer_id != actor.id:
        raise AppError(
            status_code=403,
            code="FORBIDDEN",
            message="Customers can only ask support about their own orders",
        )

    snapshot = await get_order_snapshot(order, db, redis_client)
    timeline = await get_order_timeline_and_delay(order, db, redis_client)

    answer = await _ask_gemini_with_tools(payload.question, snapshot, timeline)
    if not answer:
        answer = _synthesize_grounded_answer(payload.question, snapshot, timeline)

    return {
        "order_id": order.id,
        "answer": answer,
        "status": snapshot["status"],
        "delay_classification": timeline["delay_classification"],
        "eta_seconds": snapshot["eta_seconds"],
        "grounded_data": {
            "snapshot": snapshot,
            "timeline": timeline,
        },
    }
