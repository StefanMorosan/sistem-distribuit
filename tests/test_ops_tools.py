"""Uneltele de operare: trace după correlationId, generarea secretelor, smoke test pe un sistem real (increment 4)."""

import io
import json
import subprocess
import sys
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import trace as trace_tool  # noqa: E402  (scripts/trace.py)


def line(ts, component, event, cid="corr-1", **extra):
    return json.dumps({"timestamp": f"2026-12-02T10:00:{ts}Z", "level": "INFO", "component": component,
                       "event": event, "correlationId": cid, "result": "ok", **extra})


LOGS = [
    "INFO:     Uvicorn running on http://0.0.0.0:8001",                      # linie non-JSON
    "gateway-1  | " + line("02.000", "gateway", "gateway_request", backend="b1"),  # prefix docker compose
    line("01.000", "order-api", "order_accepted"),
    line("03.000", "payment-worker", "rpc_attempt", errorCode="PAYMENT_TIMEOUT", attempt=1),
    line("04.000", "payment-worker", "rpc_attempt", cid="corr-2"),
    "{nu este json",
]


def run_trace(args, text):
    out = io.StringIO()
    code = trace_tool.main(args, stdin=io.StringIO(text), out=out)
    return code, out.getvalue()


def test_trace_orders_one_flow_across_components_and_ignores_noise():
    code, out = run_trace(["corr-1"], "\n".join(LOGS))
    assert code == 0
    events = [l.split()[3] for l in out.splitlines()[2:]]
    assert events == ["order_accepted", "gateway_request", "rpc_attempt"]
    assert "ERR=PAYMENT_TIMEOUT" in out and "backend=b1" in out and "corr-2" not in out


def test_trace_unknown_correlation_id_exits_1():
    assert run_trace(["corr-nope"], "\n".join(LOGS))[0] == 1


def test_trace_summary_counts_errors():
    code, out = run_trace(["--summary"], "\n".join(LOGS))
    assert code == 0 and "4 evenimente JSON" in out and "payment-worker / rpc_attempt / PAYMENT_TIMEOUT" in out


def test_trace_expands_globs_itself_for_powershell(tmp_path):
    (tmp_path / "a.log").write_text(LOGS[2] + "\n", encoding="utf-8")
    (tmp_path / "b.log").write_text(LOGS[3] + "\n", encoding="utf-8")
    code, out = run_trace(["corr-1", str(tmp_path / "*.log")], "")
    assert code == 0 and "order_accepted" in out and "rpc_attempt" in out


def test_generate_secrets_creates_once_and_rotates(tmp_path):
    script = [sys.executable, str(ROOT / "scripts" / "generate_secrets.py"), "--dir", str(tmp_path)]
    first = subprocess.run(script, capture_output=True, text=True, check=True)
    token = (tmp_path / "payment_api_token.txt").read_text().strip()
    assert len(token) >= 32 and token not in first.stdout
    subprocess.run(script, capture_output=True, text=True, check=True)
    assert (tmp_path / "payment_api_token.txt").read_text().strip() == token  # nu suprascrie
    subprocess.run(script + ["--rotate"], capture_output=True, text=True, check=True)
    assert (tmp_path / "payment_api_token.txt").read_text().strip() != token


@pytest.mark.network
def test_smoke_test_passes_against_a_real_running_system(tmp_path, capsys):
    """Sistemul complet pe rețea reală (fără Docker): Payment Service cu token, 2 instanțe, gateway, worker."""
    import smoke_test

    from sds.broker import Broker
    from sds.config import load_settings
    from sds.deadline import CancelToken
    from sds.gateway import Gateway, GatewayConfig, create_gateway_app
    from sds.logs import StructuredLogger
    from sds.order_api import create_order_app
    from sds.order_service import OrderRepository
    from sds.payment_service import PaymentStore, create_payment_app
    from sds.payment_worker import run_worker
    from sds.testing import ServerThread

    quiet = StructuredLogger("t", sink=lambda _l: None)
    token = "smoke-" + "k" * 30
    repo, broker = OrderRepository(str(tmp_path / "orders.db")), Broker(str(tmp_path / "broker.db"))
    pay = ServerThread(create_payment_app(PaymentStore(str(tmp_path / "pay.db")), logger=quiet, api_token=token)).__enter__()
    b1 = ServerThread(create_order_app(repo, broker, logger=quiet)).__enter__()
    b2 = ServerThread(create_order_app(repo, broker, logger=quiet)).__enter__()
    gw = ServerThread(create_gateway_app(Gateway(GatewayConfig(backends=(b1.base_url, b2.base_url)), logger=quiet))).__enter__()
    settings = load_settings({"SDS_BROKER_DB": str(tmp_path / "broker.db"), "SDS_ORDERS_DB": str(tmp_path / "orders.db"),
                              "SDS_PAYMENT_BASE_URL": pay.base_url, "SDS_PAYMENT_API_TOKEN": token,
                              "SDS_WORKER_POLL_INTERVAL_S": "0.05", "SDS_WORKER_HEALTH_PORT": "0"})
    cancel = CancelToken()
    worker = threading.Thread(target=run_worker, args=(settings,), kwargs={"cancel": cancel, "logger": quiet})
    worker.start()
    try:
        assert smoke_test.main(["--base-url", gw.base_url, "--timeout", "15"]) == 0
    finally:
        cancel.cancel()
        worker.join(timeout=5)
        for server in (gw, b2, b1, pay):
            server.__exit__(None, None, None)
        broker.close()
    out = capsys.readouterr().out
    assert "EȘEC" not in out and "comanda ajunge în starea paid" in out
