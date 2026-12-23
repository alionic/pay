import hashlib
import json
from decimal import Decimal
from uuid import UUID, uuid4

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from payments.db.models import Currency, OutboxEvent, OutboxStatus, Payment, PaymentStatus, utcnow
from payments.repositories.outbox import OutboxRepository
from payments.repositories.payment import PaymentRepository
from payments.schemas.events import PaymentCreatedEvent
from payments.schemas.payment import PaymentCreateRequest


class PaymentNotFoundError(Exception):
    """Raised when a payment with the requested identifier does not exist."""


class IdempotencyConflictError(Exception):
    """Raised when an idempotency key is reused with a different request payload."""


def compute_request_hash(req: PaymentCreateRequest) -> str:
    canonical = {
        "amount": str(req.amount.quantize(Decimal("0.01"))),
        "currency": req.currency.value,
        "description": req.description,
        "metadata": req.metadata,
        "webhook_url": str(req.webhook_url),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


class PaymentService:
    def __init__(
        self,
        routing_key: str,
        payment_repo: PaymentRepository | None = None,
        outbox_repo: OutboxRepository | None = None,
    ) -> None:
        self._routing_key = routing_key
        self._payment_repo = payment_repo or PaymentRepository()
        self._outbox_repo = outbox_repo or OutboxRepository()

    async def create_payment(
        self,
        session: AsyncSession,
        idempotency_key: str,
        data: PaymentCreateRequest,
    ) -> tuple[Payment, bool]:
        request_hash = compute_request_hash(data)

        existing = await self._payment_repo.get_by_idempotency_key(session, idempotency_key)
        if existing is not None:
            return self._resolve_existing(existing, request_hash)

        now = utcnow()
        payment_id = uuid4()
        event_id = uuid4()
        normalized_amount = data.amount.quantize(Decimal("0.01"))
        webhook_url = str(data.webhook_url)

        payment = Payment(
            id=payment_id,
            amount=normalized_amount,
            currency=data.currency.value,
            description=data.description,
            metadata_=data.metadata,
            status=PaymentStatus.PENDING.value,
            idempotency_key=idempotency_key,
            request_hash=request_hash,
            webhook_url=webhook_url,
            created_at=now,
            updated_at=now,
        )

        event_payload = PaymentCreatedEvent(
            event_id=event_id,
            payment_id=payment_id,
            amount=normalized_amount,
            currency=Currency(data.currency.value),
            description=data.description,
            metadata=data.metadata,
            idempotency_key=idempotency_key,
            webhook_url=webhook_url,
            created_at=now,
        )

        outbox_event = OutboxEvent(
            id=event_id,
            aggregate_type="payment",
            aggregate_id=payment_id,
            event_type="payment.created",
            routing_key=self._routing_key,
            payload=event_payload.model_dump(mode="json"),
            status=OutboxStatus.PENDING.value,
            attempts=0,
            next_attempt_at=now,
            created_at=now,
        )

        self._payment_repo.add(session, payment)
        self._outbox_repo.add(session, outbox_event)

        try:
            await session.commit()
        except IntegrityError as exc:
            await session.rollback()
            concurrent = await self._payment_repo.get_by_idempotency_key(session, idempotency_key)
            if concurrent is None:
                raise exc
            return self._resolve_existing(concurrent, request_hash)

        return payment, True

    async def get_payment(self, session: AsyncSession, payment_id: UUID) -> Payment:
        payment = await self._payment_repo.get_by_id(session, payment_id)
        if payment is None:
            raise PaymentNotFoundError(f"Payment {payment_id} not found")
        return payment

    @staticmethod
    def _resolve_existing(existing: Payment, request_hash: str) -> tuple[Payment, bool]:
        if existing.request_hash != request_hash:
            raise IdempotencyConflictError(
                "Idempotency-Key has already been used with a different request payload."
            )
        return existing, False
