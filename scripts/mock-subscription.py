"""Single-use mock subscription on the smoke test's private Docker network."""

import base64
import json
import ssl
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

payload = base64.urlsafe_b64encode(json.dumps({"exp": int(time.time()) + 3600}).encode())
access = "fake." + payload.decode().rstrip("=") + ".synthetic"
grants = ["synthetic-once", "synthetic-rotated", "synthetic-final"]


class Subscription(BaseHTTPRequestHandler):
    def reply(self, body):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(json.dumps(body).encode())

    def do_POST(self):
        grant = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if (self.path != "/oauth/token" or self.server.rotation >= 2
                or grant.get("refresh_token") != grants[self.server.rotation]):
            self.send_error(401)
            return
        self.server.rotation += 1
        self.server.token = access + str(self.server.rotation)
        self.reply({"access_token": self.server.token,
                    "refresh_token": grants[self.server.rotation]})

    def do_GET(self):
        if self.headers.get("Authorization") != "Bearer " + self.server.token:
            self.send_error(401)
        elif self.path == "/backend-api/wham/usage":
            self.reply({"account_id": "test", "plan_type": "plus"})
        elif self.path == "/backend-api/codex/models":
            # Force the recreated service to use the persisted, rotated grant.
            self.server.token = "expired"
            self.reply({"models": []})
        else:
            self.send_error(404)


context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain("/cert.pem", "/key.pem")
with HTTPServer(("", 443), Subscription) as server:
    server.rotation = 0
    server.token = "expired"
    server.socket = context.wrap_socket(server.socket, server_side=True)
    server.serve_forever()
