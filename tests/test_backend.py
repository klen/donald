from unittest.mock import MagicMock

import pytest
from aio_pika.abc import AbstractExchange

from donald.backend import AMQPBackend
from donald.utils import BackendNotReadyError


async def test_amqp_subscribe_requires_connection():
    """subscribe() before connect() raises BackendNotReadyError, not AttributeError."""
    backend = AMQPBackend({})

    with pytest.raises(BackendNotReadyError):
        await backend.subscribe()


def test_amqp_backend_accepts_default_exchange():
    """The exchange setter must accept AbstractExchange (e.g., channel.default_exchange)."""
    backend = AMQPBackend({})
    default_exchange = MagicMock(spec=AbstractExchange)

    backend.exchange = default_exchange

    assert backend.exchange is default_exchange
