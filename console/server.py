import base64
import json
import os
import ssl
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = 8080
MQ_ADMIN_BASE = "https://localhost:9443/ibmmq/rest/v1/admin"
MQ_MSG_BASE = "https://localhost:9443/ibmmq/rest/v2/messaging"
ACE_APP_URL = "http://localhost:7600/apiv2/applications/EventPubSubRouter"

SSL_CTX = ssl._create_unverified_context()
ADMIN_AUTH = "Basic " + base64.b64encode(b"admin:passw0rd").decode()
APP_AUTH = "Basic " + base64.b64encode(b"app:passw0rd").decode()

TRACKED_QUEUES = [
    "AUDIT.TRANSFERS.Q",
    "ANALYTICS.LEDGER.Q",
    "COMPLIANCE.HIGHVALUE.Q",
    "ALERTS.FRAUD.Q",
    "AUDIT.TRANSFERS.DLQ",
]

CONSOLE_DIR = os.path.dirname(os.path.abspath(__file__))


def http_json(url, method="GET", headers=None, body=None, use_ssl=False):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    ctx = SSL_CTX if use_ssl else None
    with urllib.request.urlopen(req, context=ctx, timeout=6) as resp:
        raw = resp.read().decode("utf-8") if resp.status != 204 else ""
        return resp.status, raw


def get_system_status():
    queues = {q: {"depth": 0, "openInputCount": 0, "openOutputCount": 0} for q in TRACKED_QUEUES}
    mq_ok = False
    mq_error = None

    try:
        url = f"{MQ_ADMIN_BASE}/qmgr/QM1/queue?status=status.currentDepth,status.openInputCount,status.openOutputCount"
        _, raw = http_json(url, headers={"Authorization": ADMIN_AUTH}, use_ssl=True)
        payload = json.loads(raw)
        for item in payload.get("queue", []):
            name = item.get("name")
            if name in queues:
                st = item.get("status", {})
                queues[name] = {
                    "depth": st.get("currentDepth", 0),
                    "openInputCount": st.get("openInputCount", 0),
                    "openOutputCount": st.get("openOutputCount", 0),
                }
        mq_ok = True
    except Exception as exc:
        mq_error = str(exc)

    ace_ok = False
    ace_state = "offline"
    try:
        _, raw = http_json(ACE_APP_URL)
        ace_data = json.loads(raw)
        is_running = ace_data.get("active", {}).get("isRunning", False)
        ace_ok = bool(is_running)
        ace_state = "running" if is_running else "stopped"
    except Exception:
        ace_state = "unreachable"

    return {
        "mq": {"online": mq_ok, "qmgr": "QM1", "error": mq_error},
        "ace": {"online": ace_ok, "server": "PUBSUB_ROUTER_IS", "app": "EventPubSubRouter", "state": ace_state},
        "queues": queues,
    }


def mq_put(queue_name, text):
    url = f"{MQ_MSG_BASE}/qmgr/QM1/queue/{queue_name}/message"
    headers = {
        "Authorization": APP_AUTH,
        "ibm-mq-rest-csrf-token": "carbon-console",
        "Content-Type": "text/plain;charset=utf-8",
    }
    status, _ = http_json(url, method="POST", headers=headers, body=text.encode("utf-8"), use_ssl=True)
    return status


def mq_get(queue_name):
    url = f"{MQ_MSG_BASE}/qmgr/QM1/queue/{queue_name}/message"
    headers = {
        "Authorization": APP_AUTH,
        "ibm-mq-rest-csrf-token": "carbon-console",
    }
    try:
        status, raw = http_json(url, method="DELETE", headers=headers, use_ssl=True)
        return None if status == 204 else raw
    except urllib.error.HTTPError as exc:
        if exc.code == 204:
            return None
        raise


class ConsoleHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return  # Keep terminal output clean

    def _send_json(self, code, obj):
        data = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            pass

    def _send_file(self, filename, content_type):
        path = os.path.join(CONSOLE_DIR, filename)
        with open(path, "rb") as f:
            data = f.read()
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            pass

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            self._send_file("index.html", "text/html; charset=utf-8")
        elif self.path == "/api/status":
            self._send_json(200, get_system_status())
        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        body = self.rfile.read(length).decode("utf-8") if length else "{}"

        try:
            data = json.loads(body) if body.strip() else {}
        except json.JSONDecodeError:
            self._send_json(400, {"error": "Invalid JSON request body"})
            return

        try:
            if self.path == "/api/publish":
                payload = data.get("payload", "")
                if not isinstance(payload, str):
                    payload = json.dumps(payload)
                mq_put("AUDIT.TRANSFERS.Q", payload)
                self._send_json(201, {"status": "queued", "queue": "AUDIT.TRANSFERS.Q"})
            elif self.path == "/api/consume":
                queue = data.get("queue", "")
                if queue not in TRACKED_QUEUES:
                    self._send_json(400, {"error": f"Unsupported queue: {queue}"})
                    return
                msg = mq_get(queue)
                self._send_json(200, {"queue": queue, "message": msg})
            elif self.path == "/api/drain":
                queue = data.get("queue", "")
                if queue not in TRACKED_QUEUES:
                    self._send_json(400, {"error": f"Unsupported queue: {queue}"})
                    return
                msgs = []
                while len(msgs) < 50:
                    m = mq_get(queue)
                    if m is None:
                        break
                    msgs.append(m)
                self._send_json(200, {"queue": queue, "drained": len(msgs), "messages": msgs})
            else:
                self._send_json(404, {"error": "Not found"})
        except Exception as exc:
            self._send_json(502, {"error": str(exc)})


if __name__ == "__main__":
    print(f"IBM ACE/MQ Pub/Sub Observability Console running at http://localhost:{PORT}")
    ThreadingHTTPServer(("127.0.0.1", PORT), ConsoleHandler).serve_forever()