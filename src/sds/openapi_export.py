"""Generează documentele OpenAPI curente ale serviciilor HTTP, pentru export și teste de contract."""

from __future__ import annotations

import tempfile
from pathlib import Path

CONTRACT_FILES = {
    "order-api": "contracts/order-api.v1.openapi.json",
    "payment-service": "contracts/payment-service.v1.openapi.json",
}


def current_openapi() -> dict[str, dict]:
    from .broker import Broker
    from .order_api import create_order_app
    from .order_service import OrderRepository
    from .payment_service import PaymentStore, create_payment_app

    with tempfile.TemporaryDirectory() as tmp:
        broker = Broker(str(Path(tmp) / "broker.db"))
        try:
            docs = {
                "order-api": create_order_app(OrderRepository(str(Path(tmp) / "orders.db")), broker).openapi(),
                "payment-service": create_payment_app(PaymentStore(str(Path(tmp) / "payments.db"))).openapi(),
            }
        finally:
            broker.close()
    return docs
