"""HTTP routing layer (stdlib only, multithreaded: one thread per request)."""
import argparse
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from service import PaymentError, PaymentService, ValidationError
from store import JsonStore

ID = r"(?P<id>pay_[0-9a-f]+)"
ROUTES = [  # (method, pattern, handler-name)
    ("POST", rf"^/payments$", "create"),
    ("GET",  rf"^/payments$", "list"),
    ("GET",  rf"^/payments/{ID}$", "get"),
    ("POST", rf"^/payments/{ID}/authorize$", "authorize"),
    ("POST", rf"^/payments/{ID}/capture$", "capture"),
    ("POST", rf"^/payments/{ID}/void$", "void"),
    ("POST", rf"^/payments/{ID}/refund$", "refund"),
    ("GET",  rf"^/payments/{ID}/events$", "events"),
    ("GET",  rf"^/events$", "all_events"),
]


def make_server(service, host="127.0.0.1", port=8000):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # keep test output quiet
            pass

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            if not n:
                return {}
            try:
                body = json.loads(self.rfile.read(n))
            except json.JSONDecodeError:
                raise ValidationError("invalid JSON body")
            if not isinstance(body, dict):
                raise ValidationError("JSON body must be an object")
            return body

        def _send(self, status, payload):
            data = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _dispatch(self, method):
            path = self.path.split("?")[0]
            try:
                for m, pattern, name in ROUTES:
                    match = re.match(pattern, path)
                    if m == method and match:
                        return self._send(*self._call(name, match.groupdict().get("id")))
                self._send(404, {"error": "route not found"})
            except PaymentError as e:
                self._send(e.status, {"error": str(e)})
            except Exception as e:  # never leak a stack trace to the client
                self._send(500, {"error": "internal error"})

        def _call(self, name, pid):
            s = service
            if name == "create":
                b = self._body()
                return 201, s.create(b.get("amount"), b.get("currency", "USD"), b.get("description", ""))
            if name == "list":       return 200, s.list()
            if name == "get":        return 200, s.get(pid)
            if name == "authorize":  return 200, s.authorize(pid)
            if name == "void":       return 200, s.void(pid)
            if name == "capture":    return 200, s.capture(pid, self._body().get("amount"))
            if name == "refund":     return 200, s.refund(pid, self._body().get("amount"))
            if name == "events":     return 200, s.events(pid)
            if name == "all_events": return 200, s.events()

        def do_GET(self):  self._dispatch("GET")
        def do_POST(self): self._dispatch("POST")

    return ThreadingHTTPServer((host, port), Handler)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--db", default="payments.json")
    args = ap.parse_args()
    srv = make_server(PaymentService(JsonStore(args.db)), port=args.port)
    print(f"Payment gateway listening on http://127.0.0.1:{args.port}")
    srv.serve_forever()
