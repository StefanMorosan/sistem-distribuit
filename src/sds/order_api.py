"""Order API (increment 2): punctul de intrare HTTP al sistemului. Contract: contracts/order-api.v1.md.

POST /v1/orders  -> 202 Accepted: comanda este înregistrată durabil; plata se face asincron (worker).
GET  /v1/orders/{orderId} -> starea comenzii, inclusiv rezultatul plății.

API 1.2.0 (indicațiile Web Proxy, modificări compatibile):
GET  /v1/orders?offset=0&limit=20 -> o pagină de comenzi (listă cu `offset` și `limit`).
PUT  /v1/orders/{orderId} -> clientul (de ex. un nod sursă) trimite comanda cu un id ales de el; PUT este
     idempotent prin definiție: URL-ul este cheia, deci nu cere `Idempotency-Key`.
Toate răspunsurile de succes pot fi JSON sau XML, după antetul `Accept` (src/sds/representation.py).

Răspunsul 202 înseamnă „comanda există și evenimentul ei va fi publicat”, nu „plata s-a efectuat”.
Dacă broker-ul este indisponibil la POST, comanda rămâne în outbox și răspunsul este tot 202:
promisiunea făcută clientului este susținută de tranzacția locală, nu de broker.

Increment 3: GET întoarce `Cache-Control: max-age=N`, cu N ales după stare (TTL după stare). Stările
finale primesc un TTL lung, cele intermediare unul scurt. Gateway-ul respectă acest antet.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Annotated, Literal, Optional

from fastapi import FastAPI, Header, Path, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from .broker import Broker
from .http_common import (
    IDEMPOTENCY_HEADER,
    REPLAYED_HEADER,
    ApiError,
    correlation_id_of,
    error_responses,
    header_docs,
    install_http_common,
    request_hash,
    require_idempotency_key,
)
from .health import Check, add_health_routes
from .representation import MEDIA_TYPES, preferred_format, render
from .logs import StructuredLogger
from .order_service import IdempotencyConflict, OrderRecord, OrderRepository, relay_outbox
from .producer import Producer

API_VERSION = "1.2.0"

# TTL după stare. O stare finală nu se mai schimbă prin fluxul automat; `needs_reconciliation` poate deveni
# `paid` după o reconciliere manuală, deci rămâne cu TTL scurt.
FINAL_STATUSES = frozenset({"paid", "declined", "payment_failed"})
FINAL_MAX_AGE_S = 300
PENDING_MAX_AGE_S = 2

OrderStatus = Literal["accepted", "paid", "declined", "payment_failed", "needs_reconciliation"]


class CreateOrderRequest(BaseModel):
    """Câmpurile necunoscute sunt ignorate (compatibilitate înainte)."""

    model_config = ConfigDict(extra="ignore")

    amountCents: Annotated[int, Field(strict=True, ge=0, le=100_000_000)]
    currency: Annotated[str, StringConstraints(pattern=r"^[A-Z]{3}$")] = "MDL"


class OrderAccepted(BaseModel):
    orderId: str
    status: Literal["accepted"]
    amountCents: int
    currency: str
    correlationId: str
    createdAt: str


class PaymentInfo(BaseModel):
    status: Literal["captured", "declined"]
    paymentId: str


class OrderView(BaseModel):
    orderId: str
    status: OrderStatus
    amountCents: int
    currency: str
    createdAt: str
    payment: Optional[PaymentInfo] = None


class OrderPage(BaseModel):
    items: list[OrderView]
    offset: int
    limit: int
    total: int


MAX_PAGE = 100
ORDER_ID_PATTERN = r"^[A-Za-z0-9._:\-]{1,64}$"
# În OpenAPI, fiecare răspuns de succes are și varianta XML.
XML_ALTERNATIVE = {"content": {MEDIA_TYPES["xml"]: {"schema": {"type": "string", "description": "aceleași câmpuri, ca elemente XML"}}}}


def negotiate(request: Request) -> str:
    """Formatul cerut de client; 406 dacă nu acceptă nici JSON, nici XML. Se apelează ÎNAINTE de orice efect."""
    fmt = preferred_format(request.headers.get("accept"))
    if fmt is None:
        raise ApiError(406, "NOT_ACCEPTABLE", "formate suportate: application/json, application/xml")
    return fmt


def reply(model: BaseModel, fmt: str, root: str, status: int = 200, headers: Optional[dict] = None,
          item_tag: str = "item") -> Response:
    body, media_type = render(model.model_dump(mode="json"), fmt, root, item_tag)
    response = Response(content=body, status_code=status, media_type=media_type, headers=headers)
    response.headers["Vary"] = "Accept"
    return response


@dataclass
class OrderFaults:
    """Latență injectată în GET, doar pentru demonstrațiile sub încărcare (SDS_FAULT_LATENCY_MS, implicit 0).
    `time.sleep` ocupă un fir din threadpool, ca o bază de date lentă: sub încărcare, firele se epuizează
    și cererile încep să stea la coadă, adică exact saturarea pe care o observăm în măsurători."""

    latency_s: float = 0.0

    def before_read(self) -> None:
        if self.latency_s > 0:
            time.sleep(self.latency_s)


def create_order_app(repo: OrderRepository, broker: Broker, *, logger: Optional[StructuredLogger] = None,
                     faults: Optional[OrderFaults] = None) -> FastAPI:
    log = logger or StructuredLogger("order-api")
    faults = faults or OrderFaults()
    producer = Producer(broker, log)
    app = FastAPI(title="Order API", version=API_VERSION,
                  description="Punctul de intrare al sistemului. Contract: contracts/order-api.v1.md")
    app.state.repo = repo
    app.state.broker = broker
    app.state.faults = faults
    install_http_common(app, log)

    def outbox_check() -> dict:
        return {"pending": repo.pending_outbox_count()}

    # Broker-ul este o dependență opțională: fără el, comenzile intră în outbox (increment 2), deci instanța
    # rămâne utilă și nu trebuie scoasă din trafic, doar raportată `degraded`.
    add_health_routes(app, "order-api", [
        Check("ordersDb", repo.ping),
        Check("outbox", outbox_check),
        Check("broker", lambda: broker.ping(), required=False),
    ])

    @app.post(
        "/v1/orders",
        status_code=202,
        openapi_extra=header_docs(idempotency_required=True),
        response_model=OrderAccepted,
        responses={**error_responses(400, 406, 409, 422, 504), 202: XML_ALTERNATIVE},
        summary="Înregistrează o comandă (idempotent după Idempotency-Key)",
    )
    def create_order(
        body: CreateOrderRequest,
        request: Request,
        idempotency_key: Annotated[Optional[str], Header(alias=IDEMPOTENCY_HEADER)] = None,
    ) -> OrderAccepted:
        fmt = negotiate(request)
        key = require_idempotency_key(idempotency_key)
        cid = correlation_id_of(request)
        data = body.model_dump()
        try:
            record, created = repo.create_or_get(key, request_hash(data), data["amountCents"], data["currency"], cid)
        except IdempotencyConflict:
            raise ApiError(409, "IDEMPOTENCY_KEY_REUSED", "cheia a fost folosită pentru o altă comandă") from None
        headers = {"Location": f"/v1/orders/{record.order_id}"}
        if not created:
            headers[REPLAYED_HEADER] = "true"
        log.event("order_accepted" if created else "order_replayed", correlation_id=record.correlation_id,
                  message_id=record.message_id, request_id=key, result=record.order_id)
        # Publicare imediată, best effort. Dacă eșuează, evenimentul rămâne în outbox pentru worker.
        relay_outbox(repo, producer, log, message_id=record.message_id)
        return reply(_accepted(record), fmt, "order", 202, headers)

    @app.put(
        "/v1/orders/{order_id}",
        status_code=201,
        openapi_extra=header_docs(idempotency_required=False),
        response_model=OrderAccepted,
        responses={**error_responses(406, 409, 422, 504), 200: {"model": OrderAccepted, **XML_ALTERNATIVE},
                   201: XML_ALTERNATIVE},
        summary="Înregistrează o comandă cu id ales de client (idempotent prin URL)",
    )
    def put_order(
        body: CreateOrderRequest,
        request: Request,
        order_id: Annotated[str, Path(pattern=ORDER_ID_PATTERN)],
    ) -> OrderAccepted:
        fmt = negotiate(request)
        cid = correlation_id_of(request)
        data = body.model_dump()
        try:
            record, created = repo.put(order_id, request_hash(data), data["amountCents"], data["currency"], cid)
        except IdempotencyConflict:
            raise ApiError(409, "ORDER_ID_CONFLICT",
                           "comanda există deja cu alt conținut; o comandă acceptată nu se modifică") from None
        headers = {"Location": f"/v1/orders/{record.order_id}"}
        if not created:
            headers[REPLAYED_HEADER] = "true"
        log.event("order_accepted" if created else "order_replayed", correlation_id=record.correlation_id,
                  message_id=record.message_id, request_id=f"put:{order_id}", result=record.order_id, method="PUT")
        relay_outbox(repo, producer, log, message_id=record.message_id)
        return reply(_accepted(record), fmt, "order", 201 if created else 200, headers)

    @app.get(
        "/v1/orders",
        response_model=OrderPage,
        responses={**error_responses(406, 422), 200: XML_ALTERNATIVE},
        summary="O pagină de comenzi (offset, limit)",
    )
    def list_orders(
        request: Request,
        offset: Annotated[int, Query(ge=0)] = 0,
        limit: Annotated[int, Query(ge=1, le=MAX_PAGE)] = 20,
    ) -> OrderPage:
        fmt = negotiate(request)
        faults.before_read()
        records, total = repo.list(offset, limit)
        page = OrderPage(items=[_view(r, repo, broker) for r in records], offset=offset, limit=limit, total=total)
        # Lista se schimbă la fiecare comandă nouă: nu se pune în cache (gateway-ul o trimite mereu la backend).
        return reply(page, fmt, "orders", headers={"Cache-Control": "no-store"}, item_tag="order")

    @app.get(
        "/v1/orders/{order_id}",
        response_model=OrderView,
        responses={**error_responses(404, 406, 422), 200: XML_ALTERNATIVE},
        summary="Starea unei comenzi",
    )
    def get_order(order_id: str, request: Request) -> OrderView:
        fmt = negotiate(request)
        faults.before_read()
        record = repo.get(order_id)
        if record is None:
            raise ApiError(404, "ORDER_NOT_FOUND", "comanda nu există")
        view = _view(record, repo, broker)
        max_age = FINAL_MAX_AGE_S if view.status in FINAL_STATUSES else PENDING_MAX_AGE_S
        return reply(view, fmt, "order", headers={"Cache-Control": f"max-age={max_age}"})

    return app


def _accepted(record: OrderRecord) -> OrderAccepted:
    return OrderAccepted(orderId=record.order_id, status="accepted", amountCents=record.amount_cents,
                         currency=record.currency, correlationId=record.correlation_id, createdAt=record.created_at)


def _view(record: OrderRecord, repo: OrderRepository, broker: Broker) -> OrderView:
    payment = repo.payment_result(record.order_id)
    info = None
    if payment is not None:
        status = "paid" if payment["status"] == "captured" else "declined"
        info = PaymentInfo(status=payment["status"], paymentId=payment["payment_id"])
    else:
        status = "accepted"
        try:
            message = broker.status_of(record.message_id)
        except Exception:  # noqa: BLE001 - fallback: fără broker, raportăm starea sigură din baza locală
            message = None
        if message is not None and message["status"] == "dead":
            status = "payment_failed" if message["last_error"] == "PAYMENT_REJECTED" else "needs_reconciliation"
    return OrderView(orderId=record.order_id, status=status, amountCents=record.amount_cents,
                     currency=record.currency, createdAt=record.created_at, payment=info)


def create_app_from_env() -> FastAPI:
    from .config import load_settings

    s = load_settings()
    broker = Broker(s.broker_db, visibility_timeout_s=s.visibility_timeout_s, max_attempts=s.max_attempts,
                    base_backoff_s=s.base_backoff_s, max_backoff_s=s.max_backoff_s)
    import os

    faults = OrderFaults(latency_s=float(os.environ.get("SDS_FAULT_LATENCY_MS", "0")) / 1000)
    return create_order_app(OrderRepository(s.orders_db), broker, faults=faults)


def main() -> None:  # pragma: no cover - punct de intrare
    import os

    import uvicorn

    from .config import apply_env_file, load_settings

    apply_env_file()

    s = load_settings()
    for path in (s.orders_db, s.broker_db):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    uvicorn.run(create_app_from_env(), host=s.bind_host, port=s.order_api_port, access_log=False)


if __name__ == "__main__":  # pragma: no cover
    main()
