import hashlib
import hmac
import json
import time
from datetime import datetime, timezone

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends, Header, Request
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.database import get_db, get_redis
from app.errors import AppError
from app.eta import publish_status_update
from app.models import Order, OrderEvent, WebhookEvent
from app.schemas import PaymentWebhookPayload

router = APIRouter(prefix="/api/payments", tags=["payments"])

MAX_WEBHOOK_AGE_SECONDS = 300


def _parse_signature_header(header_value: str | None) -> tuple[str, str]:
    if not header_value:
        raise AppError(
            status_code=401,
            code="INVALID_SIGNATURE",
            message="Missing X-Signature header",
        )

    parts: dict[str, str] = {}
    for segment in header_value.split(","):
        if "=" not in segment:
            continue
        key, value = segment.split("=", 1)
        parts[key.strip()] = value.strip()

    ts_str = parts.get("t")
    sig_hex = parts.get("v1")
    if not ts_str or not sig_hex:
        raise AppError(
            status_code=401,
            code="INVALID_SIGNATURE",
            message="Malformed X-Signature header",
        )

    try:
        int(ts_str)
    except ValueError as exc:
        raise AppError(
            status_code=401,
            code="INVALID_SIGNATURE",
            message="Invalid timestamp in X-Signature header",
        ) from exc

    return ts_str, sig_hex


def _verify_webhook_signature(raw_body: bytes, header_value: str | None) -> None:
    ts_str, provided_sig = _parse_signature_header(header_value)
    signed_payload = f"{ts_str}.".encode("utf-8") + raw_body
    expected_sig = hmac.new(
        settings.webhook_secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(provided_sig, expected_sig):
        raise AppError(
            status_code=401,
            code="INVALID_SIGNATURE",
            message="Webhook HMAC signature verification failed",
        )

    if abs(time.time() - int(ts_str)) > MAX_WEBHOOK_AGE_SECONDS:
        raise AppError(
            status_code=400,
            code="STALE_WEBHOOK_TIMESTAMP",
            message="Webhook timestamp is outside the allowed 5-minute window",
        )


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> JSONResponse:
    raw_body = await request.body()
    _verify_webhook_signature(raw_body, x_signature)

    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
        payload = PaymentWebhookPayload.model_validate(parsed_json)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(
            status_code=400,
            code="INVALID_PAYLOAD",
            message="Webhook body must be valid JSON",
        ) from exc
    except ValidationError as exc:
        sanitized_errors = [
            {
                "loc": list(err.get("loc", [])),
                "msg": str(err.get("msg", "")),
                "type": str(err.get("type", "")),
            }
            for err in exc.errors()
        ]
        raise AppError(
            status_code=422,
            code="VALIDATION_ERROR",
            message="Webhook payload validation failed",
            details={"errors": sanitized_errors},
        ) from exc

    existing = (
        await db.execute(
            select(WebhookEvent).where(WebhookEvent.event_id == payload.id)
        )
    ).scalar_one_or_none()
    if existing is not None:
        return JSONResponse(
            status_code=200,
            content={"status": "already_processed", "event_id": payload.id},
        )

    now = datetime.now(timezone.utc)
    order_id = payload.data.order_id
    payment_status: str | None = None
    transitioned_order: Order | None = None

    if payload.type == "payment.succeeded":
        order = (
            await db.execute(
                select(Order).where(Order.id == order_id).with_for_update()
            )
        ).scalar_one_or_none()
        if order is None:
            raise AppError(
                status_code=404,
                code="ORDER_NOT_FOUND",
                message=f"Order '{order_id}' not found",
            )

        order.payment_status = "PAID"
        order.updated_at = now
        payment_status = order.payment_status

        if order.status == "PLACED":
            order.status = "ACCEPTED"
            transitioned_order = order
            db.add(
                OrderEvent(
                    order_id=order.id,
                    from_status="PLACED",
                    to_status="ACCEPTED",
                    actor_id=None,
                    reason="payment.succeeded",
                    created_at=now,
                )
            )

    db.add(
        WebhookEvent(
            event_id=payload.id,
            event_type=payload.type,
            order_id=order_id,
            processed_at=now,
        )
    )

    try:
        await db.commit()
    except IntegrityError:
        await db.rollback()
        return JSONResponse(
            status_code=200,
            content={"status": "already_processed", "event_id": payload.id},
        )

    if transitioned_order is not None:
        await publish_status_update(redis_client, db, transitioned_order)

    body: dict[str, str] = {"status": "processed", "event_id": payload.id}
    if payment_status is not None:
        body["order_id"] = order_id
        body["payment_status"] = payment_status
    return JSONResponse(status_code=200, content=body)
