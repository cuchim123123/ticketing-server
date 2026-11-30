import http.server
import json
import re
import time
import uuid

mode = "normal"
intents = {}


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
        global mode
        path = self.path.split("?")[0]
        if path == "/_sim/health":
            return self._send(200, {"status": "UP", "mode": mode, "intents": len(intents)})
        m = re.match(r"^/v1/payment_intents/([^/]+)$", path)
        if m:
            if mode == "not_found":
                return self._send(
                    404, {"error": {"code": "resource_missing", "message": "No such payment_intent"}}
                )
            pid = m.group(1)
            return self._send(200, intents.get(pid, {"id": pid, "status": "processing"}))
        return self._send(404, {"error": "not_found"})

    def do_POST(self):
        global mode
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else ""
        path = self.path.split("?")[0]
        if path == "/_sim/mode":
            data = json.loads(raw) if raw else {}
            mode = data.get("mode", "normal")
            return self._send(200, {"mode": mode})
        if path == "/v1/payment_intents":
            pid = "pi_local_" + uuid.uuid4().hex[:16]
            rec = {"id": pid, "status": "requires_confirmation", "created": int(time.time())}
            intents[pid] = rec
            return self._send(200, rec)
        m = re.match(r"^/v1/payment_intents/([^/]+)/confirm$", path)
        if m:
            pid = m.group(1)
            rec = intents.get(pid, {"id": pid})
            rec["status"] = "succeeded"
            intents[pid] = rec
            return self._send(200, rec)
        m = re.match(r"^/v1/payment_intents/([^/]+)/cancel$", path)
        if m:
            pid = m.group(1)
            rec = intents.get(pid, {"id": pid})
            rec["status"] = "canceled"
            intents[pid] = rec
            return self._send(200, rec)
        if path == "/v1/refunds":
            rid = "re_local_" + uuid.uuid4().hex[:16]
            return self._send(200, {"id": rid, "status": "succeeded"})
        return self._send(404, {"error": "not_found"})


if __name__ == "__main__":
    http.server.ThreadingHTTPServer(("0.0.0.0", 18099), Handler).serve_forever()
