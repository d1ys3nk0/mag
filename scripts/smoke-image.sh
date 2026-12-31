#!/bin/sh
set -eu
image=${1:?image required}
version=${2:-dev}
revision=${3:-$(git rev-parse HEAD)}
backend=${4:-}
if [ -z "$backend" ]; then
    sh "$0" "$image" "$version" "$revision" sqlite
    exec sh "$0" "$image" "$version" "$revision" postgres
fi
test "$(docker run --rm --pull never --network none --read-only "$image" version)" = "mag $version ($revision)"
test "$(docker image inspect -f '{{.Config.User}}' "$image")" = 65532:65532

tmp=$(mktemp -d)
project=mag-smoke-$$
compose() {
    docker compose -p "$project" -f "$tmp/compose.yml" -f "$tmp/test.yml" "$@"
}
cleanup() {
    compose down --volumes --timeout 5 >/dev/null || true
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
unset MAG_CONFIG_PATH MAG_CONFIG_BSF MAG_DATABASE_URL MAG_ENCRYPTION_KEY MAG_UPSTREAM_PRIMARY_KEY MAG_UPSTREAM_SECONDARY_KEY MAG_METRICS_TOKEN MAG_MONITORING_ADMIN_TOKEN
case "$backend" in
    sqlite)
        cp compose.yml "$tmp/"
        mkdir -m 700 "$tmp/data"
        ;;
    postgres)
        cp compose.postgres.yml "$tmp/compose.yml"
        MAG_DATABASE_URL='postgres://postgres@database:5432/postgres?sslmode=disable'
        export MAG_DATABASE_URL
        ;;
    *)
        echo "unknown smoke backend: $backend" >&2
        exit 1
        ;;
esac
cp scripts/mock-subscription.py "$tmp/"
cat > "$tmp/config.yaml" <<'YAML'
---

server:
  host: 0.0.0.0
  port: 8080
subscriptions:
  main: {provider: chatgpt}
  second: {provider: chatgpt}
groups:
  default: {subscriptions: [main], strategy: round-robin}
  pool:
    subscriptions: [main, second]
    strategy: round-robin
    models: {only: [gpt-5]}
  shared: {subscriptions: [main, second], strategy: round-robin}
YAML
MAG_CONFIG_BSF=$(base64 < "$tmp/config.yaml" | tr -d '\n')
export MAG_CONFIG_BSF
docker run --rm --pull never --network none --read-only -e MAG_CONFIG_BSF "$image" validate
unset MAG_CONFIG_BSF
cat > "$tmp/test.yml" <<YAML
---

services:
  mag: &smoke-gateway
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
YAML
if [ "$backend" = postgres ]; then
    cat >> "$tmp/test.yml" <<'YAML'
  mag-replica:
    <<: *smoke-gateway
  database:
    image: postgres:18.6
    environment:
      POSTGRES_HOST_AUTH_METHOD: trust
    healthcheck:
      test: ["CMD", "pg_isready", "-h", "127.0.0.1", "-U", "postgres"]
      interval: 1s
      timeout: 1s
      retries: 20
YAML
fi
cat >> "$tmp/test.yml" <<'YAML'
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
for name in main second; do
    printf '{"tokens":{"account_id":"%s","access_token":"fake.eyJleHAiOjF9.synthetic","refresh_token":"synthetic-%s-0"}}\n' "$name" "$name" > "$tmp/$name.json"
done
cp "$tmp/main.json" "$tmp/original"
compose up -d upstream
if [ "$backend" = postgres ]; then
    compose up -d --wait database
fi
compose run --rm -T -e MAG_CONFIG_BSF= mag validate
if compose run --rm -T mag >"$tmp/error" 2>&1; then echo 'missing credentials accepted' >&2; exit 1; fi
grep -q 'credentials' "$tmp/error"
compose run --rm -T -v "$tmp/main.json:/auth.json:ro" mag auth main --file /auth.json
cmp "$tmp/original" "$tmp/main.json"
if compose run --rm -T mag >"$tmp/error" 2>&1; then echo 'missing second subscription accepted' >&2; exit 1; fi
grep -q 'second' "$tmp/error"
sed 's/synthetic-second-0/synthetic-invalid/' "$tmp/second.json" > "$tmp/invalid.json"
compose run --rm -T -v "$tmp/invalid.json:/auth.json:ro" mag auth second --file /auth.json
if compose run --rm -T mag >"$tmp/error" 2>&1; then echo 'invalid subscription accepted' >&2; exit 1; fi
grep -q 'second' "$tmp/error"
compose run --rm -T -v "$tmp/second.json:/auth.json:ro" mag auth second --file /auth.json

# Seed valid credentials with 150 seconds remaining before starting the listener.
compose exec -T upstream python - <<'PY_SEED' > "$tmp/sessions.json"
import ssl, urllib.request
with urllib.request.urlopen("https://chatgpt.com/control/seed", context=ssl._create_unverified_context()) as response:
    print(response.read().decode())
PY_SEED
for name in main second; do
    python3 -c 'import json,sys; json.dump(json.load(open(sys.argv[1]))[sys.argv[2]], sys.stdout)' "$tmp/sessions.json" "$name" > "$tmp/seed-$name.json"
    compose run --rm -T -v "$tmp/seed-$name.json:/auth.json:ro" mag auth "$name" --file /auth.json
done

compose run --rm -T mag users create --name service
compose run --rm -T mag users create --name personal
compose run --rm -T mag keys create --name Service --user service --groups-only default,pool > "$tmp/service-key"
compose run --rm -T mag keys create --name Personal --user personal --groups-only shared > "$tmp/personal-key"
for name in service personal; do
    compose exec -T upstream python -c "import sys; open('/tmp/mag-$name-key', 'wb').write(sys.stdin.buffer.read())" < "$tmp/$name-key"
done

start() {
    compose up -d --force-recreate "$@"
    for service in "$@"; do
        wait_for_gateway "$service"
    done
}
wait_for_gateway() {
    compose exec -T upstream python - "$1" <<'PY'
import sys, time, urllib.request
for _ in range(40):
    try:
        urllib.request.urlopen(urllib.request.Request(f"http://{sys.argv[1]}:8080/readyz"), timeout=2).close()
        break
    except OSError:
        time.sleep(0.25)
else:
    raise SystemExit("MAG did not start")
PY
}
compose exec -T upstream python - <<'PY_BEFORE'
import json, ssl, urllib.request
with urllib.request.urlopen("https://chatgpt.com/control/counts", context=ssl._create_unverified_context()) as response:
    counts = json.load(response)
with open("/tmp/mag-before-rotations", "w", encoding="utf-8") as saved:
    json.dump(counts, saved)
PY_BEFORE
if [ "$backend" = postgres ]; then
    start mag mag-replica
else
    start mag
fi
docker exec "$(compose ps -q mag)" bash -c 'test -n "$BASH_VERSION"'
# Startup tokens have 150 seconds remaining. Renewal must happen
# without inference or additional usage requests, including shared groups.
compose exec -T upstream python - <<'PY_IDLE'
import json, ssl, time, urllib.request

context = ssl._create_unverified_context()
def counts():
    with urllib.request.urlopen("https://chatgpt.com/control/counts", context=context) as response:
        return json.load(response)

initial = counts()
assert initial["inference"] == 0, initial
with open("/tmp/mag-before-rotations", encoding="utf-8") as saved:
    before = json.load(saved)
expected = {name: count + 1 for name, count in before["rotations"].items()}
limit = time.monotonic() + 40
while time.monotonic() < limit:
    current = counts()
    assert current["inference"] == 0 and current["usage"] == initial["usage"], current
    if current["rotations"] == expected:
        assert current["refresh_attempts"] == before["refresh_attempts"] + len(expected), current
        break
    time.sleep(0.25)
else:
    raise SystemExit(f"idle renewal did not rotate both subscriptions: {current}")
open("/tmp/mag-idle-rotations", "w", encoding="utf-8").write(json.dumps(current["rotations"]))
print("Idle renewal rotated both subscriptions without inference or extra usage:", current)
PY_IDLE
# Recreate MAG while retaining its state. Startup must use the rotated tokens.
compose stop mag
start mag
compose exec -T upstream python - <<'PY_RESTART'
import json, ssl, urllib.request
with urllib.request.urlopen("https://chatgpt.com/control/counts", context=ssl._create_unverified_context()) as response:
    current = json.load(response)
with open("/tmp/mag-idle-rotations", encoding="utf-8") as saved:
    assert current["rotations"] == json.load(saved), current
assert current["inference"] == 0, current
print("Recreated MAG accepted persisted rotated credentials:", current)
PY_RESTART
compose exec -T upstream python - <<'PY'
import json, urllib.error, urllib.request

service = json.load(open("/tmp/mag-service-key"))["secret"]
personal = json.load(open("/tmp/mag-personal-key"))["secret"]

def request(path, session=None, model="gpt-5", key=service):
    headers = {"Content-Type": "application/json", "Originator": "codex_cli_rs"}
    if session:
        headers["session-id"] = session
    if key:
        headers["Authorization"] = "Bearer " + key
    req = urllib.request.Request("http://mag:8080" + path, json.dumps({"model": model}).encode(), headers)
    try:
        with urllib.request.urlopen(req, timeout=3) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, None

assert request("/v1/responses")[0] == 404
assert request("/default/v1/responses", key=None)[0] == 401
assert request("/default/v1/responses", key="retired-listener-token")[0] == 401
assert request("/default/v1/responses", key=personal)[0] == 401
assert request("/default/v1/responses")[0] == 200
first = request("/pool/v1/responses", "conversation-one")[1]["account"]
second = request("/pool/v1/responses", "conversation-two")[1]["account"]
assert {first, second} == {"main", "second"}
assert request("/pool/v1/responses", "conversation-one")[1]["account"] == first
assert request("/pool/v1/responses", "conversation-three", "other")[0] == 403
sticky = request("/pool/v1/responses")[1]["account"]
assert request("/pool/v1/responses")[1]["account"] == sticky
open("/tmp/mag-sticky", "w", encoding="utf-8").write(sticky)
assert request("/shared/v1/responses", "shared-one", key=personal)[0] == 200
open("/tmp/mag-binding", "w", encoding="utf-8").write(first)
PY
compose logs mag > "$tmp/logs"
if grep -Eq 'synthetic-|fake\.' "$tmp/logs"; then echo 'credential leaked to logs' >&2; exit 1; fi
compose stop mag
test "$(docker inspect -f '{{.State.ExitCode}}' "$(compose ps -aq mag)")" = 0
compose exec -T upstream python - <<'PY'
import ssl, urllib.request
urllib.request.urlopen("https://chatgpt.com/control/expire", context=ssl._create_unverified_context()).close()
PY
start mag
compose exec -T upstream python - <<'PY'
import json, urllib.request
key = json.load(open("/tmp/mag-service-key"))["secret"]
req = urllib.request.Request("http://mag:8080/pool/v1/responses", b'{"model":"gpt-5"}', {"Content-Type":"application/json", "Originator":"codex_cli_rs", "session-id":"conversation-one", "Authorization": "Bearer " + key})
with urllib.request.urlopen(req) as response:
    assert json.load(response)["account"] == open("/tmp/mag-binding", encoding="utf-8").read()
req = urllib.request.Request("http://mag:8080/pool/v1/responses", b'{"model":"gpt-5"}', {"Content-Type":"application/json", "Originator":"codex_cli_rs", "Authorization":"Bearer " + key})
with urllib.request.urlopen(req) as response:
    assert json.load(response)["account"] == open("/tmp/mag-sticky", encoding="utf-8").read()
PY
compose exec -T mag /mag keys create --name Fresh --user service --groups-only default > "$tmp/fresh-key"
compose exec -T upstream python -c "import sys; open('/tmp/mag-fresh-key', 'wb').write(sys.stdin.buffer.read())" < "$tmp/fresh-key"
gateway=mag
if [ "$backend" = postgres ]; then
    gateway=mag-replica
fi
compose exec -T upstream python - "$gateway" <<'PY'
import json, sys, urllib.request
key = json.load(open("/tmp/mag-fresh-key"))["secret"]
req = urllib.request.Request(f"http://{sys.argv[1]}:8080/default/v1/models", headers={"Authorization": "Bearer " + key})
assert urllib.request.urlopen(req, timeout=3).status == 200
PY
compose exec -T upstream python - "$gateway" <<'PY_HELD' &
import http.client, json, sys, urllib.request

key = json.load(open("/tmp/mag-fresh-key"))["secret"]
headers = {"Authorization": "Bearer " + key, "Content-Type": "application/json", "Originator": "codex_cli_rs"}
req = urllib.request.Request(f"http://{sys.argv[1]}:8080/default/v1/responses",
                             b'{"model":"gpt-5","input":"wait-for-revocation"}', headers)
try:
    urllib.request.urlopen(req, timeout=8)
except http.client.RemoteDisconnected:
    pass
else:
    raise SystemExit("revocation did not cut off the active request")
PY_HELD
held_request=$!
compose exec -T upstream python - <<'PY_STARTED'
import json, ssl, time, urllib.request

for _ in range(60):
    with urllib.request.urlopen("https://chatgpt.com/control/held", context=ssl._create_unverified_context()) as response:
        if json.load(response)["started"]:
            break
    time.sleep(0.1)
else:
    raise SystemExit("revocation fixture did not receive the request")
PY_STARTED
fresh_id=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["id"])' "$tmp/fresh-key")
compose exec -T mag /mag keys revoke "$fresh_id"
wait "$held_request"
compose exec -T upstream python - <<'PY_RELEASE'
import ssl, urllib.request
urllib.request.urlopen("https://chatgpt.com/control/release", context=ssl._create_unverified_context()).close()
PY_RELEASE
compose exec -T mag /mag logout main
compose exec -T upstream python - "$gateway" <<'PY_LOGOUT'
import json, sys, urllib.error, urllib.request

key = json.load(open("/tmp/mag-service-key"))["secret"]
req = urllib.request.Request(f"http://{sys.argv[1]}:8080/default/v1/models", headers={"Authorization": "Bearer " + key})
try:
    urllib.request.urlopen(req, timeout=3)
except urllib.error.HTTPError as error:
    assert error.code == 503
else:
    raise SystemExit("gateway used credentials after logout")
PY_LOGOUT
for name in service personal; do
    id=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["id"])' "$tmp/$name-key")
    compose exec -T mag /mag keys revoke "$id"
done
compose exec -T upstream python - "$gateway" <<'PY'
import json, sys, urllib.error, urllib.request
key = json.load(open("/tmp/mag-fresh-key"))["secret"]
req = urllib.request.Request(f"http://{sys.argv[1]}:8080/default/v1/models", headers={"Authorization": "Bearer " + key})
try:
    urllib.request.urlopen(req, timeout=3)
except urllib.error.HTTPError as error:
    assert error.code == 401
else:
    raise SystemExit("revoked key accepted")
PY
echo "MAG image passed synthetic startup, routing, policy, authentication, refresh, revocation and restart checks with $backend"
