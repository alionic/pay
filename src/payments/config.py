from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "development"
    log_level: str = "INFO"
    api_key: str = "dev-api-key-change-me"

    database_url: str = "postgresql+asyncpg://payments:payments@localhost:5432/payments"
    rabbitmq_url: str = "amqp://payments:payments@localhost:5672/"

    rabbitmq_exchange: str = "payments.exchange"
    rabbitmq_retry_exchange: str = "payments.retry.exchange"
    rabbitmq_dlx_exchange: str = "payments.dlx"
    rabbitmq_payments_queue: str = "payments.new"
    rabbitmq_dlq_queue: str = "payments.dlq"

    outbox_poll_interval_seconds: float = Field(default=0.5, gt=0)
    outbox_batch_size: int = Field(default=50, ge=1, le=500)
    outbox_max_attempts: int = Field(default=10, ge=1)
    outbox_backoff_base_seconds: float = Field(default=2.0, gt=0)

    gateway_min_delay_seconds: float = Field(default=2.0, ge=0)
    gateway_max_delay_seconds: float = Field(default=5.0, ge=0)
    gateway_success_rate: float = Field(default=0.9, ge=0.0, le=1.0)

    webhook_timeout_seconds: float = Field(default=5.0, gt=0)
    retry_max_attempts: int = Field(default=3, ge=0)
    retry_base_delay_seconds: float = Field(default=2.0, gt=0)
    consumer_prefetch_count: int = Field(default=10, ge=1)


@lru_cache
def get_settings() -> Settings:
    return Settings()
