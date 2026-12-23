from uuid import uuid4

from httpx import AsyncClient
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from conftest import TEST_API_KEY
from payments.db import OutboxEvent, OutboxStatus, Payment, PaymentStatus


def _auth_headers(idempotency_key: str | None = None) -> dict[str, str]:
    headers = {"X-API-Key": TEST_API_KEY}
    if idempotency_key is not None:
        headers["Idempotency-Key"] = idempotency_key
    return headers


def _sample_payload(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "amount": "150.50",
        "currency": "RUB",
        "description": "Order #42",
        "metadata": {"order_id": 42},
        "webhook_url": "http://webhook:8080/hooks/payments",
    }
    payload.update(overrides)
    return payload


async def test_health_endpoint_does_not_require_api_key(api_client: AsyncClient) -> None:
    response = await api_client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_missing_or_invalid_api_key_returns_401(api_client: AsyncClient) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers={"Idempotency-Key": "key-1"},
        json=_sample_payload(),
    )
    assert response.status_code == 401

    response = await api_client.post(
        "/api/v1/payments",
        headers={"X-API-Key": "wrong-key", "Idempotency-Key": "key-1"},
        json=_sample_payload(),
    )
    assert response.status_code == 401

    response = await api_client.get(f"/api/v1/payments/{uuid4()}")
    assert response.status_code == 401


async def test_create_payment_validation_errors(api_client: AsyncClient) -> None:
    # Missing Idempotency-Key
    response = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers(),
        json=_sample_payload(),
    )
    assert response.status_code == 422

    # Non-positive amount
    response = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("key-bad-amount"),
        json=_sample_payload(amount="0.00"),
    )
    assert response.status_code == 422

    # Too many decimal places
    response = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("key-bad-scale"),
        json=_sample_payload(amount="10.123"),
    )
    assert response.status_code == 422

    # Unsupported currency
    response = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("key-bad-currency"),
        json=_sample_payload(currency="GBP"),
    )
    assert response.status_code == 422

    # Invalid webhook URL
    response = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("key-bad-url"),
        json=_sample_payload(webhook_url="not-a-url"),
    )
    assert response.status_code == 422


async def test_create_payment_persists_payment_and_outbox_atomically(
    api_client: AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    response = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("order-1"),
        json=_sample_payload(),
    )
    assert response.status_code == 202
    data = response.json()
    assert data["status"] == PaymentStatus.PENDING.value
    assert data["payment_id"]
    assert data["created_at"]

    async with session_factory() as session:
        payments_count = await session.scalar(select(func.count()).select_from(Payment))
        outbox_events = list((await session.execute(select(OutboxEvent))).scalars().all())

    assert payments_count == 1
    assert len(outbox_events) == 1
    event = outbox_events[0]
    assert event.status == OutboxStatus.PENDING.value
    assert event.routing_key == "payments.new"
    assert event.event_type == "payment.created"
    assert str(event.aggregate_id) == data["payment_id"]
    assert event.payload["payment_id"] == data["payment_id"]
    assert event.payload["idempotency_key"] == "order-1"


async def test_idempotent_replay_returns_existing_payment_without_duplicates(
    api_client: AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    payload = _sample_payload()
    first = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("idem-key-1"),
        json=payload,
    )
    second = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("idem-key-1"),
        json=payload,
    )

    assert first.status_code == 202
    assert second.status_code == 202
    assert first.json()["payment_id"] == second.json()["payment_id"]

    async with session_factory() as session:
        payments_count = await session.scalar(select(func.count()).select_from(Payment))
        outbox_count = await session.scalar(select(func.count()).select_from(OutboxEvent))

    assert payments_count == 1
    assert outbox_count == 1


async def test_idempotency_key_with_different_payload_returns_409(
    api_client: AsyncClient,
) -> None:
    first = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("idem-conflict"),
        json=_sample_payload(amount="100.00"),
    )
    assert first.status_code == 202

    second = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("idem-conflict"),
        json=_sample_payload(amount="200.00"),
    )
    assert second.status_code == 409


async def test_get_payment_returns_details_and_404_for_unknown_id(
    api_client: AsyncClient,
) -> None:
    create_response = await api_client.post(
        "/api/v1/payments",
        headers=_auth_headers("order-details"),
        json=_sample_payload(),
    )
    payment_id = create_response.json()["payment_id"]

    detail_response = await api_client.get(
        f"/api/v1/payments/{payment_id}",
        headers=_auth_headers(),
    )
    assert detail_response.status_code == 200
    detail = detail_response.json()
    assert detail["payment_id"] == payment_id
    assert detail["amount"] == "150.50"
    assert detail["currency"] == "RUB"
    assert detail["description"] == "Order #42"
    assert detail["metadata"] == {"order_id": 42}
    assert detail["status"] == "pending"
    assert detail["idempotency_key"] == "order-details"
    assert detail["webhook_url"] == "http://webhook:8080/hooks/payments"
    assert detail["processed_at"] is None

    not_found_response = await api_client.get(
        f"/api/v1/payments/{uuid4()}",
        headers=_auth_headers(),
    )
    assert not_found_response.status_code == 404
