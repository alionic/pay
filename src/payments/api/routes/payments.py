from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, status

from payments.api.dependencies import (
    DbSessionDep,
    OutboxNotifierDep,
    PaymentServiceDep,
    verify_api_key,
)
from payments.db.models import Currency, PaymentStatus
from payments.schemas.payment import (
    PaymentCreateRequest,
    PaymentCreateResponse,
    PaymentDetailResponse,
)
from payments.services.payment import IdempotencyConflictError, PaymentNotFoundError

router = APIRouter(
    prefix="/api/v1/payments",
    tags=["payments"],
    dependencies=[Depends(verify_api_key)],
)


@router.post("", status_code=status.HTTP_202_ACCEPTED)
async def create_payment(
    payload: PaymentCreateRequest,
    idempotency_key: Annotated[str, Header(alias="Idempotency-Key", min_length=1, max_length=255)],
    session: DbSessionDep,
    service: PaymentServiceDep,
    notify_outbox: OutboxNotifierDep,
) -> PaymentCreateResponse:
    try:
        payment, created = await service.create_payment(
            session=session,
            idempotency_key=idempotency_key,
            data=payload,
        )
    except IdempotencyConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc

    if created:
        notify_outbox()

    return PaymentCreateResponse(
        payment_id=payment.id,
        status=PaymentStatus(payment.status),
        created_at=payment.created_at,
    )


@router.get("/{payment_id}")
async def get_payment(
    payment_id: UUID,
    session: DbSessionDep,
    service: PaymentServiceDep,
) -> PaymentDetailResponse:
    try:
        payment = await service.get_payment(session=session, payment_id=payment_id)
    except PaymentNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc

    return PaymentDetailResponse(
        payment_id=payment.id,
        amount=payment.amount,
        currency=Currency(payment.currency),
        description=payment.description,
        metadata=payment.metadata_,
        status=PaymentStatus(payment.status),
        idempotency_key=payment.idempotency_key,
        webhook_url=payment.webhook_url,
        created_at=payment.created_at,
        processed_at=payment.processed_at,
    )
