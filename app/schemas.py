from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

Role = Literal["customer", "restaurant", "rider", "admin"]
OrderStatus = Literal["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"]


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: dict[str, Any] | None = None


class ErrorEnvelope(BaseModel):
    error: ErrorDetail


class Location(BaseModel):
    lat: float
    lng: float


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0)
    restaurants: int = Field(default=0, ge=0)
    customers: int = Field(default=0, ge=0)
    near: Location
    rider_capacity: int = Field(default=2, ge=1)


class EvalRiderOut(BaseModel):
    id: str
    token: str
    capacity: int


class EvalActorOut(BaseModel):
    id: str
    token: str


class EvalActorsResponse(BaseModel):
    riders: list[EvalRiderOut]
    restaurants: list[EvalActorOut]
    customers: list[EvalActorOut]


class OrderCreateRequest(BaseModel):
    restaurant_id: str
    items: list[Any] = Field(default_factory=list)
    total: float | None = Field(default=None, ge=0)
    delivery_location: Location | None = None


class OrderResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    status: str
    payment_status: str = "PENDING"
    total: float
    items: list[Any]
    delivery_lat: float | None = None
    delivery_lng: float | None = None
    created_at: datetime
    updated_at: datetime


class OrderStatusUpdateRequest(BaseModel):
    status: OrderStatus
    reason: str | None = None


class PaymentWebhookData(BaseModel):
    order_id: str
    amount: float


class PaymentWebhookPayload(BaseModel):
    id: str
    type: str
    data: PaymentWebhookData


class RiderLocationRequest(BaseModel):
    lat: float = Field(..., ge=-90.0, le=90.0)
    lng: float = Field(..., ge=-180.0, le=180.0)


class RiderLocationResponse(BaseModel):
    rider_id: str
    lat: float
    lng: float
    online_ttl: int = 60
