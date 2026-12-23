import httpx

from payments.schemas.events import WebhookPayload


class WebhookDeliveryError(Exception):
    """Raised when webhook delivery fails due to network error or non-2xx response."""

    def __init__(self, reason: str, status_code: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.status_code = status_code


class WebhookSender:
    def __init__(self, client: httpx.AsyncClient, timeout_seconds: float = 5.0) -> None:
        self._client = client
        self._timeout = timeout_seconds

    async def send(self, url: str, payload: WebhookPayload) -> None:
        headers = {
            "Content-Type": "application/json",
            "X-Payment-Id": str(payload.payment_id),
            "X-Idempotency-Key": payload.idempotency_key,
        }
        try:
            response = await self._client.post(
                url,
                json=payload.model_dump(mode="json"),
                headers=headers,
                timeout=self._timeout,
            )
        except httpx.HTTPError as exc:
            raise WebhookDeliveryError(reason=f"HTTP request failed: {exc}") from exc

        if response.status_code < 200 or response.status_code >= 300:
            raise WebhookDeliveryError(
                reason=f"Webhook returned HTTP {response.status_code}",
                status_code=response.status_code,
            )
