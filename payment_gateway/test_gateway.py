import json
import threading
import urllib.error
import urllib.request

import pytest

from server import make_server
from service import InvalidTransition, NotFound, PaymentService, ValidationError
from store import JsonStore


@pytest.fixture
def svc(tmp_path):
    return PaymentService(JsonStore(str(tmp_path / "db.json")))


# ---------------- state machine ----------------
def test_happy_path_and_events(svc):
    p = svc.create(5000, "usd")
    assert p["status"] == "CREATED" and p["currency"] == "USD"
    svc.authorize(p["id"])
    assert svc.capture(p["id"])["status"] == "CAPTURED"
    assert svc.refund(p["id"], 2000)["status"] == "PARTIALLY_REFUNDED"
    done = svc.refund(p["id"])
    assert done["status"] == "REFUNDED" and done["refunded_amount"] == 5000
    types = [e["type"] for e in svc.events(p["id"])]
    assert types == ["payment.created", "payment.authorized", "payment.captured",
                     "payment.refunded", "payment.refunded"]
    assert all("timestamp" in e for e in svc.events())


def test_invalid_transitions(svc):
    p = svc.create(100)
    with pytest.raises(InvalidTransition):
        svc.capture(p["id"])           # not authorized yet
    svc.authorize(p["id"])
    with pytest.raises(InvalidTransition):
        svc.authorize(p["id"])         # double authorize
    svc.void(p["id"])
    with pytest.raises(InvalidTransition):
        svc.capture(p["id"])           # voided


def test_validation(svc):
    for bad in (0, -5, 1.5, "10", True, None):
        with pytest.raises(ValidationError):
            svc.create(bad)
    p = svc.create(1000)
    svc.authorize(p["id"])
    with pytest.raises(ValidationError):
        svc.capture(p["id"], 2000)     # more than authorized
    svc.capture(p["id"], 800)
    with pytest.raises(ValidationError):
        svc.refund(p["id"], 900)       # more than captured
    with pytest.raises(NotFound):
        svc.get("pay_doesnotexist")


def test_persistence_across_restart(tmp_path):
    path = str(tmp_path / "db.json")
    a = PaymentService(JsonStore(path))
    pid = a.create(700)["id"]
    a.authorize(pid)
    b = PaymentService(JsonStore(path))          # simulate restart
    assert b.get(pid)["status"] == "AUTHORIZED"
    assert len(b.events(pid)) == 2


def test_concurrent_capture_exactly_one_wins(svc):
    p = svc.create(1000)
    svc.authorize(p["id"])
    results = []

    def worker():
        try:
            svc.capture(p["id"])
            results.append("ok")
        except InvalidTransition:
            results.append("conflict")

    threads = [threading.Thread(target=worker) for _ in range(32)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert results.count("ok") == 1 and results.count("conflict") == 31
    assert [e["type"] for e in svc.events(p["id"])].count("payment.captured") == 1


# ---------------- HTTP API ----------------
@pytest.fixture
def base(svc):
    srv = make_server(svc, port=0)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()


def call(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def test_http_flow(base):
    st, p = call("POST", f"{base}/payments", {"amount": 2500, "currency": "EUR"})
    assert st == 201
    pid = p["id"]
    assert call("POST", f"{base}/payments/{pid}/capture")[0] == 409
    assert call("POST", f"{base}/payments/{pid}/authorize")[0] == 200
    assert call("POST", f"{base}/payments/{pid}/capture", {"amount": 2000})[1]["captured_amount"] == 2000
    assert call("POST", f"{base}/payments/{pid}/refund", {"amount": 500})[1]["status"] == "PARTIALLY_REFUNDED"
    assert call("GET", f"{base}/payments/{pid}")[1]["refunded_amount"] == 500
    st, events = call("GET", f"{base}/payments/{pid}/events")
    assert st == 200 and len(events) == 4
    assert call("GET", f"{base}/payments/pay_abc123")[0] == 404
    assert call("POST", f"{base}/payments", {"amount": -1})[0] == 400
    assert call("GET", f"{base}/nope")[0] == 404
