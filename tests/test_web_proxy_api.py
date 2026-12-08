"""Indicațiile Web Proxy, etapa 1: listă cu offset/limit, PUT idempotent, alegerea formatului (JSON / XML)."""

from xml.etree import ElementTree as ET

import pytest
from conftest import post_order

from sds.order_service import message_id_for
from sds.representation import preferred_format, to_xml


# ------------------------------------------------------------------ negocierea formatului
@pytest.mark.parametrize("accept,expected", [
    (None, "json"),
    ("", "json"),
    ("*/*", "json"),
    ("application/json", "json"),
    ("application/xml", "xml"),
    ("text/xml", "xml"),
    ("application/json;q=0.5, application/xml", "xml"),
    ("application/xml;q=0.2, application/json;q=0.9", "json"),
    ("application/xml, application/json", "json"),          # egalitate: JSON
    ("text/html, application/xml;q=0.1", "xml"),
    ("text/html", None),
    ("application/json;q=0", None),
])
def test_preferred_format(accept, expected):
    assert preferred_format(accept) == expected


def test_to_xml_maps_fields_to_elements_and_lists_to_repeated_elements():
    doc = ET.fromstring(to_xml("orders", {"items": [{"orderId": "A", "payment": None}, {"orderId": "B"}],
                                          "total": 2, "flag": True}, "order"))
    assert doc.tag == "orders"
    assert [o.findtext("orderId") for o in doc.find("items")] == ["A", "B"]
    assert doc.find("items")[0].tag == "order" and doc.find("items")[0].find("payment") is None
    assert doc.findtext("total") == "2" and doc.findtext("flag") == "true"


# ------------------------------------------------------------------ GET în XML
def test_get_order_as_xml(order_env):
    order_id = post_order(order_env.http).json()["orderId"]
    r = order_env.http.get(f"/v1/orders/{order_id}", headers={"Accept": "application/xml"})
    assert r.status_code == 200 and r.headers["content-type"].startswith("application/xml")
    assert r.headers["vary"] == "Accept" and r.headers["cache-control"] == "max-age=2"
    doc = ET.fromstring(r.content)
    assert doc.tag == "order" and doc.findtext("orderId") == order_id and doc.findtext("status") == "accepted"
    assert doc.find("payment") is None  # câmp null în JSON = element absent în XML
    json_view = order_env.http.get(f"/v1/orders/{order_id}").json()
    assert json_view["orderId"] == order_id and json_view["payment"] is None  # JSON neschimbat (compatibil)


def test_unsupported_format_is_406_and_post_has_no_effect(order_env):
    r = order_env.http.post("/v1/orders", json={"amountCents": 5},
                            headers={"Idempotency-Key": "k-406", "Accept": "text/html"})
    assert r.status_code == 406 and r.json()["error"]["code"] == "NOT_ACCEPTABLE"
    assert order_env.repo.list(0, 10)[1] == 0  # formatul se verifică înaintea efectului


def test_post_can_answer_in_xml(order_env):
    r = order_env.http.post("/v1/orders", json={"amountCents": 7},
                            headers={"Idempotency-Key": "k-xml", "Accept": "application/xml"})
    assert r.status_code == 202 and ET.fromstring(r.content).findtext("amountCents") == "7"
    assert r.headers["Location"].startswith("/v1/orders/ORD-")


# ------------------------------------------------------------------ listă cu offset / limit
def test_list_with_offset_and_limit(order_env):
    ids = [post_order(order_env.http, key=f"k-{i}", amount=i).json()["orderId"] for i in range(5)]
    page = order_env.http.get("/v1/orders", params={"offset": 1, "limit": 2})
    assert page.status_code == 200 and page.headers["cache-control"] == "no-store"
    body = page.json()
    assert (body["offset"], body["limit"], body["total"]) == (1, 2, 5)
    assert [o["orderId"] for o in body["items"]] == ids[1:3]
    assert order_env.http.get("/v1/orders", params={"offset": 10}).json()["items"] == []


def test_list_as_xml(order_env):
    post_order(order_env.http, key="k-a")
    post_order(order_env.http, key="k-b", amount=2)
    doc = ET.fromstring(order_env.http.get("/v1/orders", headers={"Accept": "application/xml"}).content)
    assert doc.tag == "orders" and doc.findtext("total") == "2"
    assert [o.tag for o in doc.find("items")] == ["order", "order"]


@pytest.mark.parametrize("params", [{"limit": 0}, {"limit": 101}, {"offset": -1}, {"limit": "x"}])
def test_list_rejects_invalid_paging(order_env, params):
    r = order_env.http.get("/v1/orders", params=params)
    assert r.status_code == 422 and r.json()["error"]["code"] == "INVALID_REQUEST"


# ------------------------------------------------------------------ PUT
def test_put_creates_order_with_client_id_and_one_event(order_env):
    r = order_env.http.put("/v1/orders/SRC-42", json={"amountCents": 990, "currency": "EUR"})
    assert r.status_code == 201 and r.headers["Location"] == "/v1/orders/SRC-42"
    assert r.json()["orderId"] == "SRC-42" and r.json()["currency"] == "EUR"
    assert order_env.broker.status_of(message_id_for("SRC-42"))["status"] == "ready"
    assert order_env.http.get("/v1/orders/SRC-42").json()["amountCents"] == 990


def test_put_repeated_is_idempotent_without_idempotency_key(order_env):
    first = order_env.http.put("/v1/orders/SRC-1", json={"amountCents": 10}).json()
    again = order_env.http.put("/v1/orders/SRC-1", json={"amountCents": 10})
    assert again.status_code == 200 and again.headers["Idempotent-Replayed"] == "true"
    assert again.json() == first
    leased = order_env.broker.lease()
    assert leased.message_id == message_id_for("SRC-1")
    assert order_env.broker.lease() is None  # un singur eveniment, deci o singură plată


def test_put_with_different_body_or_on_post_order_is_409(order_env):
    order_env.http.put("/v1/orders/SRC-2", json={"amountCents": 10})
    r = order_env.http.put("/v1/orders/SRC-2", json={"amountCents": 11})
    assert r.status_code == 409 and r.json()["error"]["code"] == "ORDER_ID_CONFLICT"
    posted = post_order(order_env.http).json()["orderId"]
    r = order_env.http.put(f"/v1/orders/{posted}", json={"amountCents": 1250})
    assert r.status_code == 409


def test_put_rejects_invalid_id_and_body(order_env):
    assert order_env.http.put("/v1/orders/" + "x" * 65, json={"amountCents": 1}).status_code == 422
    assert order_env.http.put("/v1/orders/bad%20id", json={"amountCents": 1}).status_code == 422
    assert order_env.http.put("/v1/orders/SRC-3", json={"amountCents": -1}).status_code == 422
