# Subscription Transparent Proxy

STP lets Codex use a named ChatGPT subscription through a local endpoint. It manages sign-in and token refresh while Codex controls the model, reasoning, tools, history and retries. STP is an independent project. Its ChatGPT integration depends on the native Codex backend, which can change between client versions.

## Docker Compose

Copy [compose.yml](compose.yml) to a private deployment directory such as `/opt/stp`. Run the following commands there on Linux. The image supports amd64 and arm64. Once a release is published, use `ghcr.io/d1ys3nk0/stp:latest` or pin a version such as `:0.1.0` for repeatable deployments. For a private package, sign in to GHCR with read access first. To try a local build, run `task docker:build` in the checkout and change the image in your deployment copy to `stp:local`. Skip the pull for local builds.

The service runs as UID and GID 65532 with a read-only root filesystem. The writable bind mount `./data:/data` holds every profile, lock and refreshed session. The image sets `STP_HOME=/data` and `STP_CREDENTIAL_STORE=file`. **The files contain unencrypted subscription credentials.** Use a private local filesystem with file locking, owner-only permissions and encrypted backups. Never share this directory with untrusted users or commit it.

### Import a dedicated session

Prepare a separate Codex session and stop using it in other clients before importing it. Replace the source path below. The temporary copy gives the container read access without changing the source file's permissions. Run the import once, before starting the service.

```sh
docker compose pull
sudo install -d -m 0700 -o 65532 -g 65532 ./data
docker compose run --rm stp add main -p chatgpt
(
  set -eu
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  sudo install -m 0600 -o 65532 -g 65532 /path/to/auth.json "$tmp/auth.json"
  docker compose run --rm -v "$tmp/auth.json:/auth.json:ro" stp auth main --file /auth.json
)
```

### Sign in on the host instead

The minimal image contains STP and CA certificates. Device and browser login require the official Codex CLI on the host. For a fresh deployment, create the state as your own user, then transfer ownership to the container user. Use `--web` in place of `--device` for browser login. A profile backed by the host keyring requires a fresh login for file storage.

```sh
(
  set -eu
  export STP_HOME="$PWD/data" STP_CREDENTIAL_STORE=file
  mkdir -m 0700 "$STP_HOME"
  stp add main -p chatgpt
  stp auth main --device
  sudo chown -R 65532:65532 "$STP_HOME"
)
```

### Run and update

```sh
docker compose run --rm stp status main
docker compose up -d
docker compose logs -f
```

The image defaults to `run main --host 0.0.0.0` inside Docker. Compose publishes only `127.0.0.1:8080` on the host. **Any client that can reach the container, including peers on its network, can use your subscription by default.** Keep the Docker network private. To use a different host port, edit the first port number in `127.0.0.1:8080:8080`. For LAN access, replace the loopback address with the intended interface address, restrict inbound traffic and use TLS and client authentication.

To select another profile, override `command` under `services.stp`. For example, to serve the profile `work` with [client authentication](#optional-client-authentication), export `STP_API_KEY` from your secret manager and add these settings under the service.

```yaml
command: ["run", "work", "--host", "0.0.0.0", "--require-api-key"]
environment:
  STP_API_KEY: ${STP_API_KEY:?Set STP_API_KEY}
```

Use `docker compose run --rm stp list` to see profiles. Stop the service before replacing a session or deleting its profile. To update a registry image while keeping the same state, run the following commands.

```sh
docker compose pull
docker compose up -d
docker compose run --rm stp status main
```

For backup, stop STP with `docker compose down`, save the entire `data` directory to encrypted storage preserving permissions and ownership, then restart with `docker compose up -d`. To restore, stop all instances using the session, restore the directory with its original ownership, check status and start one instance. An older backup may contain a refresh token that has since rotated. Sign in again if the provider rejects it.

### Docker without Compose

With the same prepared directory, run one instance using either Compose or the Docker CLI.

```sh
docker run -d --name stp --restart unless-stopped --stop-timeout 70 \
  --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  --mount "type=bind,src=$PWD/data,dst=/data" \
  -p 127.0.0.1:8080:8080 ghcr.io/d1ys3nk0/stp:latest
```

## Native installation

Build from this checkout with Go 1.27.5. Install the official Codex CLI for device or browser sign-in.

```sh
go install ./cmd/stp
stp add main -p chatgpt
stp auth main --device
stp status main
stp run main
```

## Connect Codex

Add the following to the Codex configuration you want to use, usually `~/.codex/config.toml`. Keep the top-level setting above any tables. Merge with existing settings and choose a model available to your account. STP never edits your Codex configuration.

```toml
model_provider = "stp"

[model_providers.stp]
name = "STP"
base_url = "http://127.0.0.1:8080/v1"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = true
```

Start Codex while STP is running. For a foreground native server, use Ctrl+C to stop it.

**Client authentication is off by default.** Any process that can reach the listener can consume your subscription. The default listener accepts local connections on 127.0.0.1 only. Use care on shared machines.

## Profiles

| Command | Result |
| --- | --- |
| `stp add main --provider chatgpt` | Create an empty profile without signing in |
| `stp auth main --device` | Start Codex device login |
| `stp auth main --web` | Start Codex browser login |
| `stp auth main --file ./auth.json` | Copy an existing managed Codex ChatGPT session |
| `stp list [--json]` | List profiles and whether credentials were stored |
| `stp status main [--json]` | Check the account and display available plan, usage windows, reset times and credits |
| `stp run main [--host 127.0.0.1] [--port 8080] [--require-api-key]` | Check credentials and serve a single profile |
| `stp del main` | Remove the profile and local credentials |
| `stp version` | Print version and revision |

Use a separate profile and port for each concurrent server. Stop the server before replacing credentials or deleting its profile. During a run, status can read the stored session but only the server can refresh it. List reports storage state, which may include expired or revoked sessions. Use status to check validity.

Device and web login invoke `codex login` with an isolated temporary home. File import checks the document locally and leaves the original unchanged. Only import a session you control. If two applications independently rotate the same refresh token, one may lose access. A fresh device or browser login avoids sharing a session. API-key-only files and FedRAMP workspaces are unsupported.

## Optional client authentication

Supply the same independent, high-entropy `STP_API_KEY` to both processes through your secret manager. Run `stp run main --require-api-key` and use this Codex configuration.

```toml
model_provider = "stp"

[model_providers.stp]
name = "STP"
base_url = "http://127.0.0.1:8080/v1"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = true
env_key = "STP_API_KEY"
```

The flag requires a nonempty bearer token. Without the flag, STP ignores the environment variable and accepts missing or arbitrary client authorization. It replaces the inbound bearer header with the profile's upstream authorization in both modes. Keep subscription credentials out of the client configuration.

Explicit network binds such as `--host 0.0.0.0` expose the listener beyond loopback. STP warns if client authentication is off. The listener uses plaintext HTTP. Use a protected tunnel or TLS termination and restrict network access before sending credentials or prompts across a network.

## Credential storage

STP uses the user configuration directory under `stp` or the directory specified by `STP_HOME`. Use a private, persistent directory. The path identifies the keyring entry, so moving it can require a new login.

By default, macOS Keychain or Linux Secret Service holds an encryption key for each profile. The encrypted session is replaced atomically on disk. On headless Linux without an available keyring, STP can use an unencrypted owner-only file. Set `STP_CREDENTIAL_STORE=keyring` to require keyring storage or `STP_CREDENTIAL_STORE=file` to choose owner-only files explicitly before the first login. The selection persists for that profile. Protect the directory and exclude plaintext secrets from backups and source control.

## Forwarding contract

| Local request | Destination under `https://chatgpt.com/backend-api/codex` |
| --- | --- |
| POST `/v1/responses` | `/responses` including server-sent events |
| GET `/v1/responses` | `/responses` for WebSocket upgrades |
| POST `/v1/responses/compact` | `/responses/compact` |
| GET `/v1/models` | `/models` |

STP fixes the destination, rewrites the route prefix and supplies account authorization. It strips cookies, proxy metadata, local credentials and hop-by-hop fields as required by the transport. It rejects conflicting account headers. Valid query strings and application payloads pass through unchanged, including compressed bytes, embedded URLs and error bodies. HTTP framing and header ordering can change. WebSocket connections are tunneled after the handshake.

The server checks subscription access through the ChatGPT usage endpoint before listening. An unavailable usage service can prevent startup. A rejected generation request is returned as received. An upstream 401 prompts revalidation on the next request. STP does not follow redirects, replay generation requests or switch accounts. It uses fresh upstream HTTP connections to avoid implicit transport retries, which adds connection setup time.

Custom provider settings can change what Codex sends or enables. Byte preservation alone does not establish feature parity with the built-in provider. See [verification](CONTRIBUTING.md) for what the isolated tests cover.

## License

[Apache License 2.0](LICENSE)
