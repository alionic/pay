from datetime import datetime
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from payments.db.models import Payment, PaymentStatus


class PaymentRepository:
    async def get_by_id(self, session: AsyncSession, payment_id: UUID) -> Payment | None:
        return await session.get(Payment, payment_id)

    async def get_by_idempotency_key(
        self,
        session: AsyncSession,
        idempotency_key: str,
    ) -> Payment | None:
        stmt = select(Payment).where(Payment.idempotency_key == idempotency_key)
        result = await session.execute(stmt)
        return result.scalar_one_or_none()

    def add(self, session: AsyncSession, payment: Payment) -> None:
        session.add(payment)

    async def complete_processing(
        self,
        session: AsyncSession,
        payment_id: UUID,
        new_status: PaymentStatus,
        processed_at: datetime,
    ) -> Payment | None:
        stmt = (
            update(Payment)
            .where(
                Payment.id == payment_id,
                Payment.status == PaymentStatus.PENDING.value,
            )
            .values(
                status=new_status.value,
                processed_at=processed_at,
                updated_at=processed_at,
            )
        )
        await session.execute(stmt)
        await session.flush()
        return await session.get(Payment, payment_id, populate_existing=True)

    async def mark_webhook_delivered(
        self,
        session: AsyncSession,
        payment_id: UUID,
        delivered_at: datetime,
    ) -> None:
        stmt = (
            update(Payment)
            .where(
                Payment.id == payment_id,
                Payment.webhook_delivered_at.is_(None),
            )
            .values(
                webhook_delivered_at=delivered_at,
                updated_at=delivered_at,
            )
        )
        await session.execute(stmt)
