import random
import uuid

import redis.asyncio as aioredis
from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.auth import create_access_token
from app.config import settings
from app.database import get_db, get_redis
from app.errors import AppError
from app.models import Actor
from app.schemas import (
    EvalActorOut,
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderOut,
)

router = APIRouter(prefix="/api/eval", tags=["eval"])

_COORD_OFFSET = 0.005


def _jitter(base: float) -> float:
    return round(base + random.uniform(-_COORD_OFFSET, _COORD_OFFSET), 6)


@router.post("/actors", response_model=EvalActorsResponse)
async def create_eval_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
    redis_client: aioredis.Redis = Depends(get_redis),
) -> EvalActorsResponse:
    if not settings.enable_eval_hook:
        raise AppError(
            status_code=403,
            code="EVAL_HOOK_DISABLED",
            message="Evaluation hook endpoint is disabled",
        )

    actors_to_insert: list[Actor] = []
    riders_out: list[EvalRiderOut] = []
    restaurants_out: list[EvalActorOut] = []
    customers_out: list[EvalActorOut] = []

    for idx in range(payload.riders):
        actor_id = str(uuid.uuid4())
        actors_to_insert.append(
            Actor(
                id=actor_id,
                role="rider",
                name=f"eval-rider-{idx + 1}",
                capacity=payload.rider_capacity,
                active_orders=0,
                lat=_jitter(payload.near.lat),
                lng=_jitter(payload.near.lng),
            )
        )
        riders_out.append(
            EvalRiderOut(
                id=actor_id,
                token=create_access_token(actor_id, "rider"),
                capacity=payload.rider_capacity,
            )
        )

    for idx in range(payload.restaurants):
        actor_id = str(uuid.uuid4())
        actors_to_insert.append(
            Actor(
                id=actor_id,
                role="restaurant",
                name=f"eval-restaurant-{idx + 1}",
                capacity=None,
                active_orders=0,
                lat=_jitter(payload.near.lat),
                lng=_jitter(payload.near.lng),
            )
        )
        restaurants_out.append(
            EvalActorOut(
                id=actor_id,
                token=create_access_token(actor_id, "restaurant"),
            )
        )

    for idx in range(payload.customers):
        actor_id = str(uuid.uuid4())
        actors_to_insert.append(
            Actor(
                id=actor_id,
                role="customer",
                name=f"eval-customer-{idx + 1}",
                capacity=None,
                active_orders=0,
                lat=None,
                lng=None,
            )
        )
        customers_out.append(
            EvalActorOut(
                id=actor_id,
                token=create_access_token(actor_id, "customer"),
            )
        )

    if actors_to_insert:
        db.add_all(actors_to_insert)
        await db.commit()

    if riders_out:
        async with redis_client.pipeline(transaction=True) as pipe:
            for rider in riders_out:
                pipe.hset(
                    f"rider:meta:{rider.id}",
                    mapping={
                        "capacity": str(rider.capacity),
                        "active_orders": "0",
                    },
                )
            await pipe.execute()

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
