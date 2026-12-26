import asyncio

import pytest
from confluent_kafka import KafkaError, KafkaException

from common.kafka.producer import _settle


@pytest.mark.unit
async def test_delivery_reports_keep_individual_results() -> None:
    loop = asyncio.get_running_loop()
    cancelled, first, failed, last = [loop.create_future() for _ in range(4)]
    cancelled.cancel()
    error = KafkaError(KafkaError._MSG_TIMED_OUT)
    _settle([(cancelled, None, 0), (first, None, 1), (failed, error, 2), (last, None, 3)])

    assert cancelled.cancelled()
    assert await first == 1
    with pytest.raises(KafkaException):
        await failed
    assert await last == 3
