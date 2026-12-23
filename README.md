# Payments Service

Сервис асинхронной обработки платежей: принимает запросы на оплату по HTTP API, атомарно сохраняет платёж и событие в PostgreSQL (Transactional Outbox), публикует события в RabbitMQ, обрабатывает их через эмулятор платёжного шлюза и уведомляет клиента через webhook с повторными попытками и Dead Letter Queue (DLQ).

## Архитектура

```text
Client
  │  POST /api/v1/payments (X-API-Key, Idempotency-Key)
  ▼
FastAPI (api)
  │  Транзакция: payments + outbox
  ▼
PostgreSQL
  ▲
  │  Polling (FOR UPDATE SKIP LOCKED) + wake-up сигнал
Outbox Relay (внутри api)
  │  publish (persistent, publisher confirms)
  ▼
RabbitMQ
  ├── payments.exchange  ──► payments.new
  ├── payments.retry.exchange ──► payments.retry.1 (2s) / .2 (4s) / .3 (8s) ──(TTL)──► payments.exchange
  └── payments.dlx       ──► payments.dlq
  │
  ▼
Consumer (FastStream)
  ├── 1. Эмуляция платёжного шлюза (2–5 сек, 90% succeeded / 10% failed)
  ├── 2. Атомарное обновление статуса в PostgreSQL
  ├── 3. Отправка webhook (POST webhook_url)
  └── 4. Retry (до 3 повторов с экспоненциальной задержкой) или Reject ──► payments.dlq
```

### Гарантии надёжности

- **Идемпотентность API**: обязательный заголовок `Idempotency-Key` с уникальным ограничением в БД и проверкой SHA-256 хэша запроса. Повторный запрос с тем же ключом и телом возвращает `202 Accepted` с существующим `payment_id` без создания дублей; тот же ключ с другим телом возвращает `409 Conflict`.
- **Transactional Outbox**: запись в `payments` и событие в `outbox` коммитятся в одной транзакции. Фоновый `OutboxRelay` выбирает записи с `FOR UPDATE SKIP LOCKED`, публикует их с `persist=True` и использует экспоненциальный backoff при ошибках брокера.
- **Идемпотентность consumer**: при повторной доставке сообщения (или retry webhook) уже обработанный платёж не прогоняется через шлюз повторно; если webhook уже доставлен (`webhook_delivered_at IS NOT NULL`), дубликат подтверждается и пропускается.
- **Retry и DLQ**: при ошибке отправки webhook сообщение направляется в `payments.retry.1` (2s), `payments.retry.2` (4s), `payments.retry.3` (8s) через `payments.retry.exchange`, откуда по истечении TTL возвращается в `payments.new`. После исчерпания 3 повторных попыток сообщение отклоняется (`reject(requeue=False)`) и попадает в `payments.dlq` через `payments.dlx`.

## Стек

- Python 3.12+
- FastAPI + Pydantic v2
- SQLAlchemy 2.0 (async) + asyncpg + Alembic
- PostgreSQL 16
- RabbitMQ 4.0 + FastStream
- httpx
- Docker + Docker Compose
- uv, pytest, ruff

## Структура проекта

```text
.
├── alembic/                 # Миграции БД (payments, outbox)
├── src/payments/
│   ├── api/                 # FastAPI app, зависимости и роуты (/health, /api/v1/payments)
│   ├── db/                  # SQLAlchemy Base, модели и фабрика сессий
│   ├── messaging/           # Топология RabbitMQ (exchange, retry, DLQ)
│   ├── repositories/        # Доступ к данным (PaymentRepository, OutboxRepository)
│   ├── schemas/             # Pydantic-схемы API, событий и webhook
│   ├── services/            # Бизнес-логика, шлюз (эмуляция) и отправка webhook
│   ├── workers/             # OutboxRelay и FastStream consumer
│   ├── config.py            # Настройки через переменные окружения
│   └── logging.py           # Конфигурация логирования
├── tests/                   # Автотесты (API, outbox relay, consumer)
├── compose.yaml
├── Dockerfile
└── pyproject.toml
```

## Переменные окружения

Скопируйте `.env.example` в `.env` и при необходимости скорректируйте значения:

| Переменная | По умолчанию | Описание |
| --- | --- | --- |
| `APP_ENV` | `development` | Окружение приложения |
| `LOG_LEVEL` | `INFO` | Уровень логирования |
| `API_KEY` | `dev-api-key-change-me` | Статический ключ для заголовка `X-API-Key` |
| `POSTGRES_USER` | `payments` | Пользователь PostgreSQL |
| `POSTGRES_PASSWORD` | `payments` | Пароль PostgreSQL |
| `POSTGRES_DB` | `payments` | Имя базы данных PostgreSQL |
| `DATABASE_URL` | `postgresql+asyncpg://payments:payments@postgres:5432/payments` | Строка подключения SQLAlchemy |
| `RABBITMQ_USER` | `payments` | Пользователь RabbitMQ |
| `RABBITMQ_PASSWORD` | `payments` | Пароль RabbitMQ |
| `RABBITMQ_URL` | `amqp://payments:payments@rabbitmq:5672/` | Строка подключения RabbitMQ |
| `OUTBOX_POLL_INTERVAL_SECONDS` | `0.5` | Интервал опроса таблицы `outbox` |
| `OUTBOX_BATCH_SIZE` | `50` | Размер батча для публикации из `outbox` |
| `OUTBOX_MAX_ATTEMPTS` | `10` | Максимум попыток публикации из `outbox` |
| `OUTBOX_BACKOFF_BASE_SECONDS` | `2.0` | Базовая задержка backoff для `outbox` |
| `GATEWAY_MIN_DELAY_SECONDS` | `2.0` | Минимальная задержка эмулятора шлюза |
| `GATEWAY_MAX_DELAY_SECONDS` | `5.0` | Максимальная задержка эмулятора шлюза |
| `GATEWAY_SUCCESS_RATE` | `0.9` | Вероятность успешного платежа (`0.0..1.0`) |
| `WEBHOOK_TIMEOUT_SECONDS` | `5.0` | Таймаут HTTP-запроса webhook |
| `RETRY_MAX_ATTEMPTS` | `3` | Количество повторных попыток доставки webhook |
| `RETRY_BASE_DELAY_SECONDS` | `2.0` | Базовая задержка retry (`2s`, `4s`, `8s`) |
| `CONSUMER_PREFETCH_COUNT` | `10` | RabbitMQ QoS prefetch для consumer |

## Запуск через Docker Compose

```bash
cp .env.example .env
docker compose up --build -d
```

Сервисы в `compose.yaml`:

- `postgres` — PostgreSQL 16 (с healthcheck и named volume)
- `rabbitmq` — RabbitMQ 4.0 с плагином management (`5672`, UI `15672`)
- `migrate` — однократный запуск `alembic upgrade head` перед стартом `api` и `consumer`
- `api` — FastAPI + встроенный `OutboxRelay` (`http://localhost:8000`)
- `consumer` — FastStream worker для обработки очереди `payments.new`

Полезные адреса:

- Swagger UI: `http://localhost:8000/docs`
- Healthcheck: `http://localhost:8000/health`
- RabbitMQ Management UI: `http://localhost:15672` (логин/пароль из `.env`, по умолчанию `payments` / `payments`)

Остановка контейнеров (без удаления данных в volume):

```bash
docker compose down
```

## Примеры использования API

Все эндпоинты `/api/v1/payments*` требуют заголовок `X-API-Key`.

### 1. Создание платежа

```bash
curl -i -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: dev-api-key-change-me" \
  -H "Idempotency-Key: order-1001" \
  -d '{
    "amount": "1499.90",
    "currency": "RUB",
    "description": "Оплата заказа #1001",
    "metadata": {"order_id": 1001, "customer_id": "cust_42"},
    "webhook_url": "https://example.com/webhooks/payments"
  }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "b6d9f94e-3e8a-4e2b-9f0c-2d1a7c4d8e10",
  "status": "pending",
  "created_at": "2026-12-23T15:00:00.123456Z"
}
```

### 2. Повторный запрос (идемпотентность)

Повторная отправка с тем же `Idempotency-Key` и идентичным телом вернёт `202 Accepted` и тот же `payment_id` без создания новой записи и повторной публикации события. При изменении тела запроса с тем же ключом вернётся `409 Conflict`.

### 3. Получение информации о платеже

```bash
curl -s http://localhost:8000/api/v1/payments/b6d9f94e-3e8a-4e2b-9f0c-2d1a7c4d8e10 \
  -H "X-API-Key: dev-api-key-change-me"
```

Ответ `200 OK` (после обработки):

```json
{
  "payment_id": "b6d9f94e-3e8a-4e2b-9f0c-2d1a7c4d8e10",
  "amount": "1499.90",
  "currency": "RUB",
  "description": "Оплата заказа #1001",
  "metadata": {"order_id": 1001, "customer_id": "cust_42"},
  "status": "succeeded",
  "idempotency_key": "order-1001",
  "webhook_url": "https://example.com/webhooks/payments",
  "created_at": "2026-12-23T15:00:00.123456Z",
  "processed_at": "2026-12-23T15:00:03.456789Z"
}
```

### 4. Формат webhook

При завершении обработки consumer отправляет `POST` на `webhook_url` с заголовками `X-Payment-Id`, `X-Idempotency-Key` и JSON-телом:

```json
{
  "event": "payment.processed",
  "payment_id": "b6d9f94e-3e8a-4e2b-9f0c-2d1a7c4d8e10",
  "status": "succeeded",
  "amount": "1499.90",
  "currency": "RUB",
  "description": "Оплата заказа #1001",
  "metadata": {"order_id": 1001, "customer_id": "cust_42"},
  "idempotency_key": "order-1001",
  "created_at": "2026-12-23T15:00:00.123456Z",
  "processed_at": "2026-12-23T15:00:03.456789Z"
}
```

Если получатель webhook недоступен или отвечает статусом вне `2xx`, сообщение проходит через `payments.retry.1`, `payments.retry.2`, `payments.retry.3`, а после третьей неудачной попытки попадает в `payments.dlq`, где его можно просмотреть в RabbitMQ Management UI (`Queues -> payments.dlq`).

## Локальная разработка и тестирование

```bash
uv sync --dev
uv run ruff check src tests
uv run pytest -v
```
