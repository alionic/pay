from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from payments.db.models import OutboxEvent, OutboxStatus


class OutboxRepository:
    def add(self, session: AsyncSession, event: OutboxEvent) -> None:
        session.add(event)

    async def claim_pending_batch(
        self,
        session: AsyncSession,
        limit: int,
        now: datetime,
    ) -> list[OutboxEvent]:
        stmt = (
            select(OutboxEvent)
            .where(
                OutboxEvent.status == OutboxStatus.PENDING.value,
                OutboxEvent.next_attempt_at <= now,
            )
            .order_by(OutboxEvent.created_at.asc())
            .limit(limit)
        )
        bind = session.get_bind()
        if bind.dialect.name == "postgresql":
            stmt = stmt.with_for_update(skip_locked=True)

        result = await session.execute(stmt)
        return list(result.scalars().all())
