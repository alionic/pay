from dataclasses import dataclass

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from payments.config import Settings


@dataclass(frozen=True)
class Topology:
    payments_exchange: RabbitExchange
    retry_exchange: RabbitExchange
    dlx_exchange: RabbitExchange
    payments_queue: RabbitQueue
    dlq_queue: RabbitQueue
    retry_queues: tuple[tuple[str, RabbitQueue], ...]


def build_retry_queues(settings: Settings) -> tuple[tuple[str, RabbitQueue], ...]:
    queues: list[tuple[str, RabbitQueue]] = []
    for attempt in range(1, settings.retry_max_attempts + 1):
        delay_ms = int(settings.retry_base_delay_seconds * (2 ** (attempt - 1)) * 1000)
        routing_key = f"retry.{attempt}"
        queue = RabbitQueue(
            name=f"payments.retry.{attempt}",
            durable=True,
            routing_key=routing_key,
            arguments={
                "x-message-ttl": delay_ms,
                "x-dead-letter-exchange": settings.rabbitmq_exchange,
                "x-dead-letter-routing-key": settings.rabbitmq_payments_queue,
            },
        )
        queues.append((routing_key, queue))
    return tuple(queues)


def build_topology(settings: Settings) -> Topology:
    payments_exchange = RabbitExchange(
        name=settings.rabbitmq_exchange,
        type=ExchangeType.DIRECT,
        durable=True,
    )
    retry_exchange = RabbitExchange(
        name=settings.rabbitmq_retry_exchange,
        type=ExchangeType.DIRECT,
        durable=True,
    )
    dlx_exchange = RabbitExchange(
        name=settings.rabbitmq_dlx_exchange,
        type=ExchangeType.DIRECT,
        durable=True,
    )
    payments_queue = RabbitQueue(
        name=settings.rabbitmq_payments_queue,
        durable=True,
        routing_key=settings.rabbitmq_payments_queue,
        arguments={
            "x-dead-letter-exchange": settings.rabbitmq_dlx_exchange,
            "x-dead-letter-routing-key": settings.rabbitmq_dlq_queue,
        },
    )
    dlq_queue = RabbitQueue(
        name=settings.rabbitmq_dlq_queue,
        durable=True,
        routing_key=settings.rabbitmq_dlq_queue,
    )
    retry_queues = build_retry_queues(settings)

    return Topology(
        payments_exchange=payments_exchange,
        retry_exchange=retry_exchange,
        dlx_exchange=dlx_exchange,
        payments_queue=payments_queue,
        dlq_queue=dlq_queue,
        retry_queues=retry_queues,
    )


async def declare_topology(broker: RabbitBroker, settings: Settings) -> Topology:
    topology = build_topology(settings)

    declared_payments_ex = await broker.declare_exchange(topology.payments_exchange)
    declared_retry_ex = await broker.declare_exchange(topology.retry_exchange)
    declared_dlx_ex = await broker.declare_exchange(topology.dlx_exchange)

    declared_dlq = await broker.declare_queue(topology.dlq_queue)
    await declared_dlq.bind(
        exchange=declared_dlx_ex,
        routing_key=settings.rabbitmq_dlq_queue,
    )

    declared_payments_q = await broker.declare_queue(topology.payments_queue)
    await declared_payments_q.bind(
        exchange=declared_payments_ex,
        routing_key=settings.rabbitmq_payments_queue,
    )

    for routing_key, retry_queue in topology.retry_queues:
        declared_retry_q = await broker.declare_queue(retry_queue)
        await declared_retry_q.bind(
            exchange=declared_retry_ex,
            routing_key=routing_key,
        )

    return topology
