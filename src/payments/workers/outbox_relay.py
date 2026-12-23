import asyncio
import contextlib
import logging
from datetime import timedelta
from typing import Protocol

from faststream.rabbit import Channel, RabbitBroker, RabbitExchange
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from payments.config import Settings, get_settings
from payments.db.models import OutboxStatus, utcnow
from payments.db.session import create_engine_and_sessionmaker
from payments.logging import configure_logging
from payments.messaging.topology import build_topology, declare_topology
from payments.repositories.outbox import OutboxRepository

logger = logging.getLogger(__name__)


class MessagePublisher(Protocol):
    async def publish(
        self,
        message: dict,
        *,
        exchange: RabbitExchange,
        routing_key: str,
        persist: bool,
        mandatory: bool,
        message_id: str,
        headers: dict[str, object],
    ) -> object: ...


class OutboxRelay:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        broker: MessagePublisher,
        settings: Settings,
        outbox_repo: OutboxRepository | None = None,
    ) -> None:
        self._session_factory = session_factory
        self._broker = broker
        self._settings = settings
        self._topology = build_topology(settings)
        self._outbox_repo = outbox_repo or OutboxRepository()
        self._wake_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._task: asyncio.Task[None] | None = None

    def notify(self) -> None:
        self._wake_event.set()

    async def publish_pending_once(self) -> int:
        now = utcnow()
        async with self._session_factory() as session:
            events = await self._outbox_repo.claim_pending_batch(
                session,
                limit=self._settings.outbox_batch_size,
                now=now,
            )
            if not events:
                return 0

            for event in events:
                try:
                    await self._broker.publish(
                        event.payload,
                        exchange=self._topology.payments_exchange,
                        routing_key=event.routing_key,
                        persist=True,
                        mandatory=True,
                        message_id=str(event.id),
                        headers={
                            "x-event-type": event.event_type,
                            "x-retry-count": 0,
                        },
                    )
                except Exception as exc:
                    event.attempts += 1
                    event.last_error = str(exc)[:1000]
                    if event.attempts >= self._settings.outbox_max_attempts:
                        event.status = OutboxStatus.FAILED.value
                        logger.error(
                            "Outbox event %s reached max attempts (%d) and was marked failed: %s",
                            event.id,
                            event.attempts,
                            exc,
                        )
                    else:
                        base_delay = self._settings.outbox_backoff_base_seconds
                        delay = min(base_delay * (2 ** (event.attempts - 1)), 60.0)
                        event.next_attempt_at = now + timedelta(seconds=delay)
                        logger.warning(
                            "Failed to publish outbox event %s (attempt %d), retrying in %.1fs: %s",
                            event.id,
                            event.attempts,
                            delay,
                            exc,
                        )
                else:
                    event.status = OutboxStatus.PUBLISHED.value
                    event.published_at = now
                    event.last_error = None
                    logger.info(
                        "Published outbox event %s (%s) to %s",
                        event.id,
                        event.event_type,
                        event.routing_key,
                    )

            await session.commit()
            return len(events)

    async def run(self) -> None:
        logger.info("Outbox relay started")
        while not self._stop_event.is_set():
            try:
                processed = await self.publish_pending_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Unexpected error in outbox relay loop")
                processed = 0

            if processed >= self._settings.outbox_batch_size:
                continue

            self._wake_event.clear()
            try:
                await asyncio.wait_for(
                    self._wake_event.wait(),
                    timeout=self._settings.outbox_poll_interval_seconds,
                )
            except TimeoutError:
                continue
        logger.info("Outbox relay stopped")

    async def start(self) -> None:
        if isinstance(self._broker, RabbitBroker):
            await self._broker.connect()
            await declare_topology(self._broker, self._settings)
        self._stop_event.clear()
        self._task = asyncio.create_task(self.run(), name="outbox-relay")

    async def stop(self) -> None:
        self._stop_event.set()
        self._wake_event.set()
        if self._task is not None:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        if isinstance(self._broker, RabbitBroker):
            await self._broker.stop()


def build_relay_broker(settings: Settings) -> RabbitBroker:
    return RabbitBroker(
        settings.rabbitmq_url,
        default_channel=Channel(publisher_confirms=True),
    )


async def _main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    engine, session_factory = create_engine_and_sessionmaker(settings.database_url)
    broker = build_relay_broker(settings)
    relay = OutboxRelay(session_factory=session_factory, broker=broker, settings=settings)

    await relay.start()
    try:
        await asyncio.Event().wait()
    finally:
        await relay.stop()
        await engine.dispose()


if __name__ == "__main__":
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_main())
