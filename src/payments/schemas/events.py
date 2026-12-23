from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field

from payments.db.models import Currency, PaymentStatus


class PaymentCreatedEvent(BaseModel):
    event_id: UUID
    payment_id: UUID
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str
    webhook_url: str
    created_at: datetime


class WebhookPayload(BaseModel):
    event: str = "payment.processed"
    payment_id: UUID
    status: PaymentStatus
    amount: Decimal
    currency: Currency
    description: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    idempotency_key: str
    created_at: datetime
    processed_at: datetime
