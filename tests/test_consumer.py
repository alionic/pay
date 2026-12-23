from decimal import Decimal
from uuid import uuid4

import pytest
from faststream.exceptions import RejectMessage
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.db.models import Currency, Payment, PaymentStatus, utcnow
from payments.schemas.events import PaymentCreatedEvent, WebhookPayload
from payments.services.webhook import WebhookDeliveryError
from payments.workers.consumer import PaymentConsumerProcessor


class StubGateway:
    def __init__(self, status: PaymentStatus = PaymentStatus.SUCCEEDED) -> None:
        self.status = status
        self.calls = 0

    async def process(self, payment_id, amount, currency) -> PaymentStatus:
        self.calls += 1
        return self.status


class StubWebhookSender:
    def __init__(self, should_fail: bool = False) -> None:
        self.should_fail = should_fail
        self.sent: list[tuple[str, WebhookPayload]] = []

    async def send(self, url: str, payload: WebhookPayload) -> None:
        if self.should_fail:
            raise WebhookDeliveryError(reason="HTTP 503", status_code=503)
        self.sent.append((url, payload))


async def _seed_payment(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    status: PaymentStatus = PaymentStatus.PENDING,
    webhook_delivered: bool = False,
) -> tuple[Payment, PaymentCreatedEvent]:
    now = utcnow()
    payment_id = uuid4()
    event_id = uuid4()
    payment = Payment(
        id=payment_id,
        amount=Decimal("99.95"),
        currency=Currency.USD.value,
        description="Subscription",
        metadata_={"plan": "pro"},
        status=status.value,
        idempotency_key=f"key-{payment_id}",
        request_hash="abc123",
        webhook_url="http://client:9000/webhook",
        created_at=now,
        processed_at=None if status == PaymentStatus.PENDING else now,
        webhook_delivered_at=now if webhook_delivered else None,
        updated_at=now,
    )
    async with session_factory() as session:
        session.add(payment)
        await session.commit()

    event = PaymentCreatedEvent(
        event_id=event_id,
        payment_id=payment_id,
        amount=Decimal("99.95"),
        currency=Currency.USD,
        description="Subscription",
        metadata={"plan": "pro"},
        idempotency_key=payment.idempotency_key,
        webhook_url=payment.webhook_url,
        created_at=now,
    )
    return payment, event


async def test_consumer_processes_succeeded_payment_and_sends_webhook(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment, event = await _seed_payment(session_factory)
    gateway = StubGateway(PaymentStatus.SUCCEEDED)
    webhook = StubWebhookSender()
    retries: list[tuple[int, str]] = []

    async def schedule_retry(evt: PaymentCreatedEvent, next_retry: int, err: str) -> None:
        retries.append((next_retry, err))

    processor = PaymentConsumerProcessor(
        session_factory=session_factory,
        gateway=gateway,
        webhook_sender=webhook,
        schedule_retry=schedule_retry,
        max_retries=3,
    )

    await processor.handle_event(event, retry_count=0)

    assert gateway.calls == 1
    assert retries == []
    assert len(webhook.sent) == 1
    url, payload = webhook.sent[0]
    assert url == "http://client:9000/webhook"
    assert payload.payment_id == payment.id
    assert payload.status == PaymentStatus.SUCCEEDED

    async with session_factory() as session:
        stored = await session.get(Payment, payment.id)
    assert stored is not None
    assert stored.status == PaymentStatus.SUCCEEDED.value
    assert stored.processed_at is not None
    assert stored.webhook_delivered_at is not None


async def test_consumer_handles_gateway_failure_status(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment, event = await _seed_payment(session_factory)
    gateway = StubGateway(PaymentStatus.FAILED)
    webhook = StubWebhookSender()

    async def schedule_retry(evt: PaymentCreatedEvent, next_retry: int, err: str) -> None:
        raise AssertionError("retry should not be scheduled when webhook succeeds")

    processor = PaymentConsumerProcessor(
        session_factory=session_factory,
        gateway=gateway,
        webhook_sender=webhook,
        schedule_retry=schedule_retry,
        max_retries=3,
    )

    await processor.handle_event(event, retry_count=0)

    assert webhook.sent[0][1].status == PaymentStatus.FAILED
    async with session_factory() as session:
        stored = await session.get(Payment, payment.id)
    assert stored is not None
    assert stored.status == PaymentStatus.FAILED.value
    assert stored.webhook_delivered_at is not None


async def test_consumer_retries_webhook_without_rerunning_gateway_then_dlqs(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payment, event = await _seed_payment(session_factory)
    gateway = StubGateway(PaymentStatus.SUCCEEDED)
    webhook = StubWebhookSender(should_fail=True)
    retries: list[int] = []

    async def schedule_retry(evt: PaymentCreatedEvent, next_retry: int, err: str) -> None:
        retries.append(next_retry)

    processor = PaymentConsumerProcessor(
        session_factory=session_factory,
        gateway=gateway,
        webhook_sender=webhook,
        schedule_retry=schedule_retry,
        max_retries=3,
    )

    await processor.handle_event(event, retry_count=0)
    await processor.handle_event(event, retry_count=1)
    await processor.handle_event(event, retry_count=2)

    assert retries == [1, 2, 3]
    assert gateway.calls == 1

    with pytest.raises(RejectMessage):
        await processor.handle_event(event, retry_count=3)

    assert gateway.calls == 1
    async with session_factory() as session:
        stored = await session.get(Payment, payment.id)
    assert stored is not None
    assert stored.status == PaymentStatus.SUCCEEDED.value
    assert stored.webhook_delivered_at is None


async def test_consumer_skips_duplicate_after_webhook_delivered(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    _, event = await _seed_payment(
        session_factory,
        status=PaymentStatus.SUCCEEDED,
        webhook_delivered=True,
    )
    gateway = StubGateway(PaymentStatus.FAILED)
    webhook = StubWebhookSender(should_fail=True)

    async def schedule_retry(evt: PaymentCreatedEvent, next_retry: int, err: str) -> None:
        raise AssertionError("retry should not be called for duplicate message")

    processor = PaymentConsumerProcessor(
        session_factory=session_factory,
        gateway=gateway,
        webhook_sender=webhook,
        schedule_retry=schedule_retry,
        max_retries=3,
    )

    await processor.handle_event(event, retry_count=0)
    assert gateway.calls == 0
    assert webhook.sent == []


async def test_consumer_rejects_unknown_payment_to_dlq(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    now = utcnow()
    event = PaymentCreatedEvent(
        event_id=uuid4(),
        payment_id=uuid4(),
        amount=Decimal("10.00"),
        currency=Currency.EUR,
        description="Ghost",
        metadata={},
        idempotency_key="ghost-key",
        webhook_url="http://client:9000/webhook",
        created_at=now,
    )
    processor = PaymentConsumerProcessor(
        session_factory=session_factory,
        gateway=StubGateway(),
        webhook_sender=StubWebhookSender(),
        schedule_retry=lambda evt, n, err: None,  # type: ignore[arg-type,return-value]
        max_retries=3,
    )

    with pytest.raises(RejectMessage):
        await processor.handle_event(event, retry_count=0)
