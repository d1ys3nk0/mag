"""Synthetic rotating subscriptions for the isolated container smoke test."""

import base64
import json
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

def access_token(name, count, lifetime=3600):
    payload = base64.urlsafe_b64encode(json.dumps({"exp": int(time.time()) + lifetime}).encode())
    return "fake." + payload.decode().rstrip("=") + f".synthetic-{name}-{count}"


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
            with self.server.lock:
                self.server.refresh_attempts += 1
                for name in ("main", "second"):
                    count = self.server.rotations[name]
                    if grant == f"synthetic-{name}-{count}":
                        count += 1
                        self.server.rotations[name] = count
                        token = access_token(name, count)
                        self.server.tokens[name] = token
                        self.reply({"access_token": token,
                                    "refresh_token": f"synthetic-{name}-{count}"})
                        return
            self.send_error(401)
            return
        account = self.authorized()
        if account and self.path in ("/backend-api/codex/responses", "/backend-api/codex/responses/compact"):
            with self.server.lock:
                self.server.inference += 1
            if json.loads(body).get("input") == "wait-for-revocation":
                self.server.held.set()
                self.server.release.wait(timeout=15)
                self.close_connection = True
                return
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
        target = urlsplit(self.path)
        if self.path == "/control/seed":
            with self.server.lock:
                sessions = {}
                for name, count in self.server.rotations.items():
                    token = access_token(name, count, 150)
                    self.server.tokens[name] = token
                    sessions[name] = {"tokens": {"account_id": name, "access_token": token,
                                                 "refresh_token": f"synthetic-{name}-{count}"}}
                self.reply(sessions)
            return
        if self.path == "/control/counts":
            with self.server.lock:
                self.reply({"rotations": dict(self.server.rotations),
                            "refresh_attempts": self.server.refresh_attempts,
                            "usage": self.server.usage, "inference": self.server.inference})
            return
        if self.path == "/control/held":
            self.reply({"started": self.server.held.is_set()})
            return
        if self.path == "/control/release":
            self.server.release.set()
            self.reply({"released": True})
            return
        if self.path == "/control/expire":
            self.server.tokens = {"main": "expired", "second": "expired"}
            self.reply({"expired": True})
            return
        account = self.authorized()
        if not account:
            return
        if self.path == "/backend-api/wham/usage":
            with self.server.lock:
                self.server.usage += 1
            self.reply({"account_id": account, "plan_type": "plus"})
        elif target.path == "/backend-api/codex/models":
            query = parse_qs(target.query, keep_blank_values=True)
            if not any(query.get("client_version", [])) or "type" in query:
                self.send_error(400)
                return
            self.reply({"models": []})
        else:
            self.send_error(404)


context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain("/cert.pem", "/key.pem")
with ThreadingHTTPServer(("", 443), Subscription) as server:
    server.lock = threading.Lock()
    server.usage = 0
    server.inference = 0
    server.refresh_attempts = 0
    server.held = threading.Event()
    server.release = threading.Event()
    server.rotations = {"main": 0, "second": 0}
    server.tokens = {"main": "expired", "second": "expired"}
    server.socket = context.wrap_socket(server.socket, server_side=True)
    server.serve_forever()
