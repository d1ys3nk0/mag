#!/bin/sh
set -eu
image=${1:?image required}
version=${2:-dev}
revision=${3:-$(git rev-parse HEAD)}
test "$(docker run --rm --pull never --network none --read-only "$image" version)" = "stp $version ($revision)"
test "$(docker image inspect -f '{{.Config.User}}' "$image")" = 65532:65532

# Use a private project and a fresh bind mount, even on a working installation.
tmp=$(mktemp -d)
project=stp-smoke-$$
compose() {
    docker compose -p "$project" -f "$tmp/compose.yml" -f "$tmp/test.yml" "$@"
}
cleanup() {
    compose down --timeout 5 >/dev/null || true
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
cp compose.yml "$tmp/"
cp scripts/mock-subscription.py "$tmp/"
mkdir -m 700 "$tmp/data"
cat > "$tmp/test.yml" <<YAML
---

services:
  stp:
    image: "$image"
    pull_policy: never
    user: "$(id -u):$(id -g)"
    restart: "no"
    ports: !reset []
    environment:
      SSL_CERT_FILE: /cert.pem
    volumes:
      - ./cert.pem:/cert.pem:ro
  upstream:
    image: python:3.13-slim
    command: python /mock-subscription.py
    volumes:
      - ./cert.pem:/cert.pem:ro
      - ./key.pem:/key.pem:ro
      - ./mock-subscription.py:/mock-subscription.py:ro
    networks:
      default:
        aliases: [chatgpt.com, auth.openai.com]
networks:
  default:
    internal: true
YAML
cat > "$tmp/cert.cnf" <<'EOF_CERT'
[req]
distinguished_name=dn
prompt=no
x509_extensions=ext
[dn]
CN=chatgpt.com
[ext]
subjectAltName=DNS:chatgpt.com,DNS:auth.openai.com
EOF_CERT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$tmp/cert.cnf" \
    -keyout "$tmp/key.pem" -out "$tmp/cert.pem" 2>"$tmp/openssl.log" || {
    cat "$tmp/openssl.log" >&2
    exit 1
}
echo '{"tokens":{"account_id":"test","access_token":"fake.eyJleHAiOjF9.synthetic","refresh_token":"synthetic-once"}}' > "$tmp/auth.json"
cp "$tmp/auth.json" "$tmp/original"
if docker run --rm --network none --read-only "$image" add main -p chatgpt >"$tmp/error" 2>&1; then exit 1; fi
grep -q /data "$tmp/error"
compose up -d upstream
compose run --rm -T stp add main -p chatgpt
if compose run --rm -T stp >"$tmp/error" 2>&1; then exit 1; fi
grep -q 'no ChatGPT credentials' "$tmp/error"
sed 's/synthetic-once/synthetic-invalid/' "$tmp/original" > "$tmp/invalid.json"
compose run --rm -T -v "$tmp/invalid.json:/auth.json:ro" stp auth main --file /auth.json
if compose run --rm -T stp >"$tmp/error" 2>&1; then exit 1; fi
grep -q 'reauthenticate' "$tmp/error"
compose run --rm -T -v "$tmp/auth.json:/auth.json:ro" stp auth main --file /auth.json
cmp "$tmp/original" "$tmp/auth.json"
compose run --rm -T stp list --json | grep -q '"authenticated":true'

start_and_probe() {
    compose up -d --force-recreate stp
    compose exec -T upstream python - <<'PY' || { echo "STP probe failed" >&2; exit 1; }
import json, time, urllib.request
for _ in range(30):
    try:
        with urllib.request.urlopen("http://stp:8080/v1/models", timeout=2) as response:
            assert json.load(response) == {"models": []}
        break
    except OSError:
        time.sleep(0.3)
else:
    raise SystemExit("STP did not serve models")
PY
}
start_and_probe
if compose run --rm -T stp del main >"$tmp/error" 2>&1; then exit 1; fi
grep -q 'profile is in use' "$tmp/error"
check_logs() {
    compose logs stp > "$tmp/logs"
    if grep -Eq 'synthetic-|fake\.' "$tmp/logs"; then exit 1; fi
}
check_logs
compose stop stp
test "$(docker inspect -f '{{.State.ExitCode}}' "$(compose ps -aq stp)")" = 0
start_and_probe
check_logs
echo "STP image passed refresh, locking and recreation checks"
