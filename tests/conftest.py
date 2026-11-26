import random

import pytest

from sds.broker import Broker
from sds.consumer import OrderStore
from sds.logs import StructuredLogger
from sds.producer import Producer, build_message
from sds.testing import FakeClock


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def make_broker(tmp_path, clock):
    created = []

    def _make(**kwargs):
        opts = dict(visibility_timeout_s=10, max_attempts=3, base_backoff_s=1, max_backoff_s=8,
                    now=clock, rng=random.Random(1))
        opts.update(kwargs)
        broker = Broker(str(tmp_path / f"broker-{len(created)}.db"), **opts)
        created.append(broker)
        return broker

    yield _make
    for b in created:
        b.close()


@pytest.fixture
def store(tmp_path):
    s = OrderStore(str(tmp_path / "orders.db"))
    yield s
    s.close()


@pytest.fixture
def captured_logs():
    lines = []
    return lines, StructuredLogger("test", sink=lines.append)


def order_message(message_id="msg-1", correlation_id="corr-1", order_id="ORD-1", amount=1250):
    return build_message(
        "order.submitted", correlation_id, {"orderId": order_id, "amountCents": amount}, message_id=message_id
    )


@pytest.fixture
def producer(make_broker, captured_logs):
    broker = make_broker()
    return broker, Producer(broker, StructuredLogger("producer", sink=lambda _l: None))
