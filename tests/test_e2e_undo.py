"""E2E-03: a failed order is undone, with real HTTP to the engine and from it to the services."""

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from django.core.management import call_command

from flow_core.execution import service

AUTHOR = {"Authorization": "Bearer staff"}
APPROVER = {"Authorization": "Bearer approver"}


class Shop(ThreadingHTTPServer):
    """Stock, payment and shipping. The payment service charges and then hangs up."""

    def __init__(self):
        super().__init__(("127.0.0.1", 0), ShopHandler)
        self.calls = []
        self.charged = False


class ShopHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.calls.append(f"GET {self.path}")
        if self.server.charged:
            self._answer(200, {"id": 81})
        else:
            self._answer(404, {})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or "{}")
        self.server.calls.append(f"POST {self.path} {json.dumps(body)}")
        if self.path == "/api/charge":
            self.server.charged = True
            self.close_connection = True
            return
        self._answer(422 if self.path == "/api/ship" else 200, {})

    def _answer(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):
        """Quiet."""


@pytest.fixture
def shop():
    server = Shop()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()
    thread.join()


def _post(path, body, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": path,
        "body": body,
        **extra,
    }


ORDER = {"order": "$.input.order"}
FLOW = {
    "input": {"fields": [{"name": "order", "type": "string", "required": True}]},
    "start": "reserve",
    "steps": {
        "reserve": _post(
            "/api/reserve", ORDER, next="charge", compensate=_post("/api/release", ORDER)
        ),
        "charge": _post(
            "/api/charge",
            ORDER,
            next="ship",
            save={"charge_id": "$.response.body.id"},
            confirm={"path": "/api/charges/{order}", "path_params": ORDER},
            compensate=_post("/api/refund", {"charge": "$.vars.charge_id"}),
        ),
        "ship": _post(
            "/api/ship",
            ORDER,
            next="done",
            confirm={"path": "/api/shipments/{order}", "path_params": ORDER},
            no_return=True,
        ),
        "done": {"type": "end", "outcome": "shipped"},
    },
}


def test_order_that_cannot_be_shipped_is_undone(live_server, settings, shop):
    settings.RULE_ENGINE_HTTP_SENDER = "flow_integrations.http.sender.RequestsSender"
    service.save_connector(
        "acme",
        "shop",
        base_url=f"http://127.0.0.1:{shop.server_port}",
        allowed_methods=["GET", "POST"],
        allowed_path_prefixes=["/api/"],
        auth_profiles={},
        require_auth=False,
    )
    api = f"{live_server.url}/flows"

    def call(method, path, data=None, headers=AUTHOR):
        response = requests.request(method, f"{api}/{path}", json=data, headers=headers, timeout=10)
        assert response.status_code < 300, response.text
        return response.json()

    call("POST", "flows/", {"slug": "order", "name": "Order", "run_permission": "flows.run"})
    call("PUT", "flows/order/draft/", {"definition": FLOW})
    submitted = call("POST", "flows/order/submit/")["version"]
    approval = {"definition_hash": submitted["definition_hash"]}
    call("POST", "flows/order/approve/", approval, headers=APPROVER)
    run = call("POST", "flows/order/runs/", {"input": {"order": "A-1"}, "mode": "async"})["run"]
    assert run["status"] == "PENDING"

    for _ in range(10):  # cron runs it every few seconds
        call_command("rule_engine_process_due")
        run = call("GET", f"runs/{run['id']}/")["run"]
        if run["finished_at"]:
            break

    assert (run["status"], run["error_code"]) == ("COMPENSATED", "HTTP_422")
    assert (run["failed_step"], run["needs_attention"]) == ("ship", False)
    order = '{"order": "A-1"}'
    assert shop.calls == [
        f"POST /api/reserve {order}",
        f"POST /api/charge {order}",
        "GET /api/charges/A-1",
        f"POST /api/ship {order}",
        'POST /api/refund {"charge": 81}',
        f"POST /api/release {order}",
    ]
