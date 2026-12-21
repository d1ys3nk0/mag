"""Synthetic rotating subscriptions for the isolated container smoke test."""

import base64
import json
import ssl
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

payload = base64.urlsafe_b64encode(json.dumps({"exp": int(time.time()) + 3600}).encode())
access = "fake." + payload.decode().rstrip("=") + ".synthetic"


class Subscription(BaseHTTPRequestHandler):
    def reply(self, body):
        data = json.dumps(body).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.path == "/oauth/token":
            grant = json.loads(body).get("refresh_token", "")
            for name in ("main", "second"):
                count = self.server.rotations[name]
                if grant == f"synthetic-{name}-{count}":
                    count += 1
                    self.server.rotations[name] = count
                    token = f"{access}-{name}-{count}"
                    self.server.tokens[name] = token
                    self.reply({"access_token": token,
                                "refresh_token": f"synthetic-{name}-{count}"})
                    return
            self.send_error(401)
            return
        account = self.authorized()
        if account and self.path in ("/backend-api/codex/responses", "/backend-api/codex/responses/compact"):
            self.reply({"account": account})
        elif account:
            self.send_error(404)

    def authorized(self):
        account = self.headers.get("Chatgpt-Account-Id")
        if account not in self.server.tokens or self.headers.get("Authorization") != "Bearer " + self.server.tokens[account]:
            self.send_error(401)
            return None
        return account

    def do_GET(self):
        if self.path == "/control/expire":
            self.server.tokens = {"main": "expired", "second": "expired"}
            self.reply({"expired": True})
            return
        account = self.authorized()
        if not account:
            return
        if self.path == "/backend-api/wham/usage":
            self.reply({"account_id": account, "plan_type": "plus"})
        elif self.path == "/backend-api/codex/models":
            self.reply({"models": []})
        else:
            self.send_error(404)


context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain("/cert.pem", "/key.pem")
with ThreadingHTTPServer(("", 443), Subscription) as server:
    server.rotations = {"main": 0, "second": 0}
    server.tokens = {"main": "expired", "second": "expired"}
    server.socket = context.wrap_socket(server.socket, server_side=True)
    server.serve_forever()
