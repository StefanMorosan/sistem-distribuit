"""Secrete și configurare externă (increment 4)."""

import json

import pytest
from conftest import FAST_POLICY, order_message
from fastapi.testclient import TestClient

from sds import config
from sds.config import load_settings, read_secret
from sds.consumer import Outcome, process_one
from sds.deadline import Deadline
from sds.logs import StructuredLogger
from sds.payment_client import PaymentClient
from sds.payment_service import PaymentStore, create_payment_app
from sds.payment_worker import PaymentEffect
from sds.resilience import CircuitBreaker
from sds.testing import FakeClock

TOKEN = "tok-" + "x" * 40


@pytest.fixture
def secured(tmp_path, logs):
    store = PaymentStore(str(tmp_path / "p.db"))
    app = create_payment_app(store, logger=StructuredLogger("payment-service", sink=logs), api_token=TOKEN)
    return store, TestClient(app)


def pay(http, auth=None):
    headers = {"Idempotency-Key": "pay-ORD-1"}
    if auth is not None:
        headers["Authorization"] = auth
    return http.post("/v1/payments", json={"orderId": "ORD-1", "amountCents": 5}, headers=headers)


def test_payment_service_requires_bearer_token(secured):
    store, http = secured
    for auth in (None, "Bearer wrong", f"Basic {TOKEN}", TOKEN, f"Bearer {TOKEN}x"):
        r = pay(http, auth)
        assert r.status_code == 401 and r.json()["error"]["code"] == "UNAUTHORIZED"
        assert r.headers["WWW-Authenticate"] == "Bearer"
    assert store.get("pay-ORD-1") is None  # nicio cerere neautorizată nu a atins starea
    assert pay(http, f"Bearer {TOKEN}").status_code == 201
    assert http.get("/v1/payments/pay-ORD-1").status_code == 401


def test_token_never_appears_in_logs(secured, logs):
    _, http = secured
    pay(http, f"Bearer {TOKEN}")
    pay(http, "Bearer wrong-token-value")
    raw = json.dumps(list(logs))
    assert TOKEN not in raw and "wrong-token-value" not in raw


def test_service_without_configured_token_stays_open_for_local_development(tmp_path):
    http = TestClient(create_payment_app(PaymentStore(str(tmp_path / "p.db")), logger=StructuredLogger("x", sink=lambda _l: None)))
    assert pay(http).status_code == 201


def test_client_sends_token_and_wrong_token_is_a_config_error_not_a_rejection(secured):
    _, http = secured
    good = PaymentClient(http, policy=FAST_POLICY, sleep=lambda _s: None, api_token=TOKEN)
    assert good.charge(idempotency_key="pay-A", order_id="A", amount_cents=1, currency="MDL", correlation_id="c",
                       deadline=Deadline(5)).status == "captured"
    breaker = CircuitBreaker("payment-service", min_calls=1, window=5, open_s=5, clock=FakeClock())
    bad = PaymentClient(http, policy=FAST_POLICY, sleep=lambda _s: None, api_token="y" * 32, breaker=breaker)
    outcome = bad.charge(idempotency_key="pay-B", order_id="B", amount_cents=1, currency="MDL", correlation_id="c",
                         deadline=Deadline(5))
    assert outcome.status == "unavailable" and outcome.error_code == "UNAUTHORIZED" and outcome.attempts == 1
    assert breaker.state == "open"  # worker-ul va face pauză până se corectează configurația


def test_wrong_token_does_not_send_valid_orders_to_dead_letter(secured, order_env):
    _, http = secured
    client = PaymentClient(http, policy=FAST_POLICY, sleep=lambda _s: None, api_token="z" * 32)
    effect = PaymentEffect(order_env.repo, client, deadline_s=5)
    order_env.broker.publish(order_message("m-auth", order_id="ORD-AUTH"))
    assert process_one(order_env.broker, effect, StructuredLogger("w", sink=lambda _l: None)) is Outcome.RETRY
    assert order_env.broker.status_of("m-auth")["status"] == "ready"


def test_secret_is_read_from_file_and_missing_file_stops_startup(tmp_path):
    secret = tmp_path / "token.txt"
    secret.write_text(TOKEN + "\n", encoding="utf-8")
    assert read_secret("SDS_PAYMENT_API_TOKEN", {"SDS_PAYMENT_API_TOKEN_FILE": str(secret)}) == TOKEN
    assert load_settings({"SDS_PAYMENT_API_TOKEN_FILE": str(secret)}).payment_api_token == TOKEN
    with pytest.raises(ValueError, match="_FILE"):
        read_secret("SDS_PAYMENT_API_TOKEN", {"SDS_PAYMENT_API_TOKEN_FILE": str(tmp_path / "lipsa.txt")})


def test_secret_not_in_repr_and_redacted():
    settings = load_settings({"SDS_PAYMENT_API_TOKEN": TOKEN})
    assert TOKEN not in repr(settings)
    assert settings.redacted()["payment_api_token"] == "***"
    assert load_settings({}).redacted()["payment_api_token"] == ""


def test_too_short_token_is_rejected():
    with pytest.raises(ValueError, match="prea scurt"):
        load_settings({"SDS_PAYMENT_API_TOKEN": "abc"}).validate()


def test_config_command_prints_redacted_config_and_fails_on_invalid(monkeypatch, capsys, tmp_path):
    monkeypatch.chdir(tmp_path)  # fără .env
    monkeypatch.setenv("SDS_PAYMENT_API_TOKEN", TOKEN)
    monkeypatch.setenv("SDS_CACHE_URL", "redis://:parola-secreta@redis:6379/0")
    assert config.main() == 0
    out = capsys.readouterr().out
    data = json.loads(out)
    assert data["valid"] and data["settings"]["payment_api_token"] == "***"
    assert TOKEN not in out and "parola-secreta" not in out and data["cacheUrl"] == "redis://:***@redis:6379/0"

    monkeypatch.setenv("SDS_RPC_DEADLINE_S", "60")
    assert config.main() == 2
    assert json.loads(capsys.readouterr().out)["valid"] is False


def test_env_file_is_applied_without_overriding_real_environment(monkeypatch, tmp_path):
    (tmp_path / ".env").write_text("SDS_GW_PORT=9100\nSDS_LOG_LEVEL=ERROR\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("SDS_GW_PORT", raising=False)
    monkeypatch.setenv("SDS_LOG_LEVEL", "WARNING")
    config.apply_env_file()
    import os

    assert os.environ["SDS_GW_PORT"] == "9100" and os.environ["SDS_LOG_LEVEL"] == "WARNING"
