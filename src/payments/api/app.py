from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from payments.api.routes import health, payments
from payments.config import Settings, get_settings
from payments.db.session import create_engine_and_sessionmaker
from payments.logging import configure_logging
from payments.workers.outbox_relay import OutboxRelay, build_relay_broker


def create_app(
    settings: Settings | None = None,
    *,
    enable_outbox_relay: bool = True,
) -> FastAPI:
    resolved_settings = settings or get_settings()
    configure_logging(resolved_settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.settings = resolved_settings
        engine, session_factory = create_engine_and_sessionmaker(resolved_settings.database_url)
        app.state.engine = engine
        app.state.session_factory = session_factory

        relay: OutboxRelay | None = None
        if enable_outbox_relay:
            broker = build_relay_broker(resolved_settings)
            relay = OutboxRelay(
                session_factory=session_factory,
                broker=broker,
                settings=resolved_settings,
            )
            await relay.start()
        app.state.outbox_relay = relay

        try:
            yield
        finally:
            if relay is not None:
                await relay.stop()
            await engine.dispose()

    app = FastAPI(
        title="Payments Service",
        description="Asynchronous payment processing module with outbox publishing and webhooks.",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    app.state.outbox_relay = None

    app.include_router(health.router)
    app.include_router(payments.router)
    return app


app = create_app()
