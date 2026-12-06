import http.server
import json
import os
import re
import threading
import time
import uuid

LOCK = threading.Lock()
STATE = {
    "mode": "normal",
    "timeout_seconds": 8.0,
    "intents": {},
    "idempotency": {},
}


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = self.path.split("?")[0]
        with LOCK:
            mode = STATE["mode"]
            intents_count = len(STATE["intents"])
        if path == "/_sim/health":
            return self._send(200, {"status": "UP", "mode": mode, "intents": intents_count})
        m = re.match(r"^/v1/payment_intents/([^/]+)$", path)
        if m:
            if mode == "timeout":
                time.sleep(STATE["timeout_seconds"])
                return self._send(504, {"error": {"code": "gateway_timeout", "message": "Simulated timeout"}})
            if mode == "server_error":
                return self._send(500, {"error": {"code": "api_error", "message": "Simulated provider 500"}})
            if mode == "not_found":
                return self._send(
                    404, {"error": {"code": "resource_missing", "message": "No such payment_intent"}}
                )
            pid = m.group(1)
            with LOCK:
                rec = dict(STATE["intents"].get(pid, {"id": pid, "status": "processing"}))
            return self._send(200, rec)
        return self._send(404, {"error": "not_found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else ""
        path = self.path.split("?")[0]
        idem_key = self.headers.get("Idempotency-Key")

        if path == "/_sim/mode":
            data = json.loads(raw) if raw else {}
            with LOCK:
                STATE["mode"] = data.get("mode", "normal")
                if "timeout_seconds" in data:
                    STATE["timeout_seconds"] = float(data["timeout_seconds"])
                resp = {"mode": STATE["mode"], "timeout_seconds": STATE["timeout_seconds"]}
            return self._send(200, resp)

        if path == "/_sim/reset":
            with LOCK:
                STATE["mode"] = "normal"
                STATE["intents"].clear()
                STATE["idempotency"].clear()
            return self._send(200, {"reset": True, "mode": "normal"})

        with LOCK:
            mode = STATE["mode"]
            timeout_sec = STATE["timeout_seconds"]

        if mode == "timeout":
            time.sleep(timeout_sec)
            return self._send(504, {"error": {"code": "gateway_timeout", "message": "Simulated timeout"}})
        if mode == "server_error":
            return self._send(500, {"error": {"code": "api_error", "message": "Simulated provider 500"}})

        if path == "/v1/payment_intents":
            with LOCK:
                cache_key = f"create:{idem_key}" if idem_key else None
                if cache_key and cache_key in STATE["idempotency"]:
                    return self._send(200, dict(STATE["idempotency"][cache_key]))
                pid = "pi_local_" + uuid.uuid4().hex[:16]
                rec = {
                    "id": pid,
                    "status": "requires_confirmation",
                    "client_secret": f"{pid}_secret_local",
                    "created": int(time.time()),
                }
                STATE["intents"][pid] = rec
                if cache_key:
                    STATE["idempotency"][cache_key] = rec
                return self._send(200, dict(rec))

        m = re.match(r"^/v1/payment_intents/([^/]+)/confirm$", path)
        if m:
            pid = m.group(1)
            with LOCK:
                rec = STATE["intents"].get(pid, {"id": pid, "client_secret": f"{pid}_secret_local"})
                rec["status"] = "succeeded"
                STATE["intents"][pid] = rec
                return self._send(200, dict(rec))

        m = re.match(r"^/v1/payment_intents/([^/]+)/cancel$", path)
        if m:
            pid = m.group(1)
            with LOCK:
                rec = STATE["intents"].get(pid, {"id": pid})
                rec["status"] = "canceled"
                STATE["intents"][pid] = rec
                return self._send(200, dict(rec))

        if path == "/v1/refunds":
            with LOCK:
                cache_key = f"refund:{idem_key}" if idem_key else None
                if cache_key and cache_key in STATE["idempotency"]:
                    return self._send(200, dict(STATE["idempotency"][cache_key]))
                rid = "re_local_" + uuid.uuid4().hex[:16]
                rec = {"id": rid, "status": "succeeded"}
                if cache_key:
                    STATE["idempotency"][cache_key] = rec
                return self._send(200, rec)

        return self._send(404, {"error": "not_found"})


if __name__ == "__main__":
    host = os.environ.get("STRIPE_SIM_HOST", "127.0.0.1")
    port = int(os.environ.get("STRIPE_SIM_PORT", "18099"))
    http.server.ThreadingHTTPServer((host, port), Handler).serve_forever()
