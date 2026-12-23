import hmac
from collections.abc import AsyncIterator, Callable
from typing import Annotated

from fastapi import Depends, HTTPException, Request, status
from fastapi.security import APIKeyHeader
from sqlalchemy.ext.asyncio import AsyncSession

from payments.config import Settings
from payments.services.payment import PaymentService

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def get_app_settings(request: Request) -> Settings:
    return request.app.state.settings


SettingsDep = Annotated[Settings, Depends(get_app_settings)]


def verify_api_key(
    api_key: Annotated[str | None, Depends(api_key_header)],
    settings: SettingsDep,
) -> None:
    if not api_key or not hmac.compare_digest(api_key, settings.api_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API key.",
        )


async def get_db_session(request: Request) -> AsyncIterator[AsyncSession]:
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        yield session


DbSessionDep = Annotated[AsyncSession, Depends(get_db_session)]


def get_payment_service(settings: SettingsDep) -> PaymentService:
    return PaymentService(routing_key=settings.rabbitmq_payments_queue)


PaymentServiceDep = Annotated[PaymentService, Depends(get_payment_service)]


def get_outbox_notifier(request: Request) -> Callable[[], None]:
    relay = getattr(request.app.state, "outbox_relay", None)
    if relay is None:
        return lambda: None
    return relay.notify


OutboxNotifierDep = Annotated[Callable[[], None], Depends(get_outbox_notifier)]
