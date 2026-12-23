import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx
from faststream import AckPolicy, FastStream
from faststream.exceptions import RejectMessage
from faststream.rabbit import Channel, RabbitBroker
from faststream.rabbit.annotations import RabbitMessage
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from payments.config import get_settings
from payments.db.models import Currency, PaymentStatus, utcnow
from payments.db.session import create_engine_and_sessionmaker
from payments.logging import configure_logging
from payments.messaging.topology import build_topology, declare_topology
from payments.repositories.payment import PaymentRepository
from payments.schemas.events import PaymentCreatedEvent, WebhookPayload
from payments.services.gateway import PaymentGateway
from payments.services.webhook import WebhookDeliveryError, WebhookSender

logger = logging.getLogger(__name__)

RetryScheduler = Callable[[PaymentCreatedEvent, int, str], Awaitable[None]]


def extract_retry_count(headers: dict[str, object] | None) -> int:
    if not headers:
        return 0
    raw = headers.get("x-retry-count", 0)
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return 0


class PaymentConsumerProcessor:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        gateway: PaymentGateway,
        webhook_sender: WebhookSender,
        schedule_retry: RetryScheduler,
        max_retries: int = 3,
        payment_repo: PaymentRepository | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._gateway = gateway
        self._webhook_sender = webhook_sender
        self._schedule_retry = schedule_retry
        self._max_retries = max_retries
        self._payment_repo = payment_repo or PaymentRepository()

    async def handle_event(self, event: PaymentCreatedEvent, retry_count: int = 0) -> None:
        async with self._session_factory() as session:
            payment = await self._payment_repo.get_by_id(session, event.payment_id)
            if payment is None:
                logger.error("Payment %s not found; routing message to DLQ", event.payment_id)
                raise RejectMessage()
            needs_processing = payment.status == PaymentStatus.PENDING.value
            payment_id = payment.id
            amount = payment.amount
            currency = payment.currency

        if needs_processing:
            result_status = await self._gateway.process(
                payment_id=payment_id,
                amount=amount,
                currency=currency,
            )
            async with self._session_factory() as session:
                payment = await self._payment_repo.complete_processing(
                    session,
                    payment_id=payment_id,
                    new_status=result_status,
                    processed_at=utcnow(),
                )
                await session.commit()
                if payment is None:
                    logger.error("Payment %s disappeared during processing", event.payment_id)
                    raise RejectMessage()

        if payment.webhook_delivered_at is not None:
            logger.info(
                "Webhook already delivered for payment %s; skipping duplicate message",
                payment.id,
            )
            return

        payload = WebhookPayload(
            payment_id=payment.id,
            status=PaymentStatus(payment.status),
            amount=payment.amount,
            currency=Currency(payment.currency),
            description=payment.description,
            metadata=payment.metadata_,
            idempotency_key=payment.idempotency_key,
            created_at=payment.created_at,
            processed_at=payment.processed_at or utcnow(),
        )
        webhook_url = payment.webhook_url

        try:
            await self._webhook_sender.send(webhook_url, payload)
        except (WebhookDeliveryError, Exception) as exc:
            error_message = str(exc)
            if retry_count < self._max_retries:
                next_retry = retry_count + 1
                logger.warning(
                    "Webhook delivery failed for payment %s (attempt %d/%d), scheduling retry: %s",
                    event.payment_id,
                    retry_count + 1,
                    self._max_retries + 1,
                    error_message,
                )
                await self._schedule_retry(event, next_retry, error_message)
                return

            logger.error(
                "Webhook delivery exhausted all %d retry attempts for payment %s; routing to DLQ",
                self._max_retries,
                event.payment_id,
            )
            raise RejectMessage() from exc

        async with self._session_factory() as session:
            await self._payment_repo.mark_webhook_delivered(session, event.payment_id, utcnow())
            await session.commit()

        logger.info("Webhook delivered successfully for payment %s", event.payment_id)


@dataclass
class _ConsumerState:
    engine: AsyncEngine | None = None
    http_client: httpx.AsyncClient | None = None
    processor: PaymentConsumerProcessor | None = None


settings = get_settings()
configure_logging(settings.log_level)

topology = build_topology(settings)
broker = RabbitBroker(
    settings.rabbitmq_url,
    default_channel=Channel(
        prefetch_count=settings.consumer_prefetch_count,
        publisher_confirms=True,
    ),
)
app = FastStream(broker)
_state = _ConsumerState()


async def _publish_retry(event: PaymentCreatedEvent, next_retry: int, last_error: str) -> None:
    routing_key = f"retry.{next_retry}"
    await broker.publish(
        event.model_dump(mode="json"),
        exchange=topology.retry_exchange,
        routing_key=routing_key,
        persist=True,
        mandatory=True,
        message_id=str(event.event_id),
        headers={
            "x-event-type": "payment.created",
            "x-retry-count": next_retry,
            "x-last-error": last_error[:500],
        },
    )


@app.after_startup
async def on_startup() -> None:
    await declare_topology(broker, settings)
    engine, session_factory = create_engine_and_sessionmaker(settings.database_url)
    http_client = httpx.AsyncClient()
    gateway = PaymentGateway(
        min_delay_seconds=settings.gateway_min_delay_seconds,
        max_delay_seconds=settings.gateway_max_delay_seconds,
        success_rate=settings.gateway_success_rate,
    )
    webhook_sender = WebhookSender(
        client=http_client,
        timeout_seconds=settings.webhook_timeout_seconds,
    )
    _state.engine = engine
    _state.http_client = http_client
    _state.processor = PaymentConsumerProcessor(
        session_factory=session_factory,
        gateway=gateway,
        webhook_sender=webhook_sender,
        schedule_retry=_publish_retry,
        max_retries=settings.retry_max_attempts,
    )
    logger.info("Payment consumer started (queue=%s)", settings.rabbitmq_payments_queue)


@app.after_shutdown
async def on_shutdown() -> None:
    if _state.http_client is not None:
        await _state.http_client.aclose()
        _state.http_client = None
    if _state.engine is not None:
        await _state.engine.dispose()
        _state.engine = None
    _state.processor = None
    logger.info("Payment consumer stopped")


@broker.subscriber(
    topology.payments_queue,
    topology.payments_exchange,
    ack_policy=AckPolicy.REJECT_ON_ERROR,
)
async def process_payment(event: PaymentCreatedEvent, msg: RabbitMessage) -> None:
    if _state.processor is None:
        raise RuntimeError("Consumer processor is not initialized")

    retry_count = extract_retry_count(msg.headers)
    await _state.processor.handle_event(event, retry_count=retry_count)
