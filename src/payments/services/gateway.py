import asyncio
import logging
import random
from decimal import Decimal
from uuid import UUID

from payments.db.models import PaymentStatus

logger = logging.getLogger(__name__)


class PaymentGateway:
    """Simulated external payment gateway with configurable delay and success rate."""

    def __init__(
        self,
        min_delay_seconds: float = 2.0,
        max_delay_seconds: float = 5.0,
        success_rate: float = 0.9,
    ) -> None:
        self._min_delay = min_delay_seconds
        self._max_delay = max(max_delay_seconds, min_delay_seconds)
        self._success_rate = success_rate

    async def process(
        self,
        payment_id: UUID,
        amount: Decimal,
        currency: str,
    ) -> PaymentStatus:
        delay = random.uniform(self._min_delay, self._max_delay)
        await asyncio.sleep(delay)

        status = (
            PaymentStatus.SUCCEEDED
            if random.random() < self._success_rate
            else PaymentStatus.FAILED
        )
        logger.info(
            "Gateway processed payment %s (%s %s) in %.2fs -> %s",
            payment_id,
            amount,
            currency,
            delay,
            status.value,
        )
        return status
