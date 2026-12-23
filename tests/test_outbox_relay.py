from datetime import timedelta
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.config import Settings
from payments.db.models import OutboxEvent, OutboxStatus, utcnow
from payments.workers.outbox_relay import OutboxRelay


class FakePublisher:
    def __init__(self, should_fail: bool = False) -> None:
        self.should_fail = should_fail
        self.published: list[dict[str, object]] = []

    async def publish(
        self,
        message: dict,
        *,
        exchange: object,
        routing_key: str,
        persist: bool,
        mandatory: bool,
        message_id: str,
        headers: dict[str, object],
    ) -> None:
        if self.should_fail:
            raise RuntimeError("broker unavailable")
        self.published.append(
            {
                "message": message,
                "exchange": exchange,
                "routing_key": routing_key,
                "persist": persist,
                "mandatory": mandatory,
                "message_id": message_id,
                "headers": headers,
            }
        )


async def _seed_outbox_event(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    attempts: int = 0,
) -> OutboxEvent:
    now = utcnow()
    event = OutboxEvent(
        id=uuid4(),
        aggregate_type="payment",
        aggregate_id=uuid4(),
        event_type="payment.created",
        routing_key="payments.new",
        payload={"payment_id": str(uuid4())},
        status=OutboxStatus.PENDING.value,
        attempts=attempts,
        next_attempt_at=now - timedelta(seconds=1),
        created_at=now,
    )
    async with session_factory() as session:
        session.add(event)
        await session.commit()
    return event


async def test_relay_publishes_pending_events_and_marks_published(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event = await _seed_outbox_event(session_factory)
    publisher = FakePublisher()
    settings = Settings(database_url="sqlite+aiosqlite:///:memory:")
    relay = OutboxRelay(session_factory=session_factory, broker=publisher, settings=settings)

    processed = await relay.publish_pending_once()
    assert processed == 1
    assert len(publisher.published) == 1
    call = publisher.published[0]
    assert call["routing_key"] == "payments.new"
    assert call["persist"] is True
    assert call["mandatory"] is True
    assert call["message_id"] == str(event.id)
    assert call["headers"] == {"x-event-type": "payment.created", "x-retry-count": 0}

    async with session_factory() as session:
        stored = await session.get(OutboxEvent, event.id)
    assert stored is not None
    assert stored.status == OutboxStatus.PUBLISHED.value
    assert stored.published_at is not None
    assert stored.last_error is None


async def test_relay_applies_backoff_on_failure_and_skips_future_events(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event = await _seed_outbox_event(session_factory)
    publisher = FakePublisher(should_fail=True)
    settings = Settings(
        database_url="sqlite+aiosqlite:///:memory:",
        outbox_max_attempts=3,
        outbox_backoff_base_seconds=5.0,
    )
    relay = OutboxRelay(session_factory=session_factory, broker=publisher, settings=settings)

    processed = await relay.publish_pending_once()
    assert processed == 1

    async with session_factory() as session:
        stored = await session.get(OutboxEvent, event.id)
    assert stored is not None
    assert stored.status == OutboxStatus.PENDING.value
    assert stored.attempts == 1
    assert stored.last_error == "broker unavailable"
    assert stored.next_attempt_at > utcnow().replace(tzinfo=None)

    # Not due yet -> should not be claimed again immediately
    publisher.should_fail = False
    processed_again = await relay.publish_pending_once()
    assert processed_again == 0
    assert publisher.published == []


async def test_relay_marks_event_failed_after_max_attempts(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    event = await _seed_outbox_event(session_factory, attempts=2)
    publisher = FakePublisher(should_fail=True)
    settings = Settings(
        database_url="sqlite+aiosqlite:///:memory:",
        outbox_max_attempts=3,
    )
    relay = OutboxRelay(session_factory=session_factory, broker=publisher, settings=settings)

    await relay.publish_pending_once()

    async with session_factory() as session:
        stored = await session.get(OutboxEvent, event.id)
    assert stored is not None
    assert stored.status == OutboxStatus.FAILED.value
    assert stored.attempts == 3
    assert stored.last_error == "broker unavailable"
