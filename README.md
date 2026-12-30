# Model Access Gateway

MAG serves chat, embeddings and speech-to-text through group-scoped OpenAI-compatible endpoints and proxies native APIs such as MinerU, GLiNER, pyannote and video services. Groups can combine ChatGPT subscriptions with self-hosted inference servers. MAG manages ChatGPT sign-in, token refresh, subscription selection and conversation affinity. The ChatGPT integration depends on the native Codex backend, which can change between client versions.

## Configure and run

MAG supports Linux on amd64 and arm64. Build with Go 1.27.5 and install the official Codex CLI for device or browser sign-in.

```sh
go install ./cmd/mag
cp config.example.yaml config.yaml
mag validate
mag auth main --device
mag keys create --name "Codex" --group default
mag status
mag run
```

Store the generated key secret for the Codex provider and use the explicit `/default/v1` URL shown in [Connect Codex](#connect-codex).

The example listens on `0.0.0.0` for container use. Change `server.host` to `127.0.0.1` for a native installation unless network access is intended. MAG selects the configuration from `--config PATH`, then `MAG_CONFIG`, then `./config.yaml`. `validate` checks the file offline without opening the credential store.

The configuration declares subscriptions and groups. Subscription names can contain letters, digits, underscores and hyphens, beginning with an alphanumeric character and limited to 64 characters. Group names use lowercase letters, digits and interior hyphens, up to 64 characters. Each group has unique subscription references and the `round-robin` strategy. The subscription provider is `chatgpt`. Self-hosted servers are declared in `upstreams`.

```yaml
---

server:
  host: 127.0.0.1
  port: 8080
subscriptions:
  main: {provider: chatgpt}
  work: {provider: chatgpt}
groups:
  default:
    subscriptions: [main]
    strategy: round-robin
  pool:
    subscriptions: [main, work]
    strategy: round-robin
    models:
      only:
        - gpt-5
        - regex: 'o[0-9]+'
  restricted:
    subscriptions: [work, main]
    strategy: round-robin
    models:
      deny: [legacy-model]
```

`models` must contain exactly one of `only` and `deny`. The two rules are mutually exclusive. Omitting `models` allows all models. Literals match the entire model name exactly. Regex entries use Go RE2 syntax and also match the entire name, so `o[0-9]+` matches `o12` and does not match `prefix-o12`. Empty entries, duplicates, invalid expressions and expressions that match an empty string are rejected, with universal patterns such as `.*` permitted. Model restrictions filter model discovery and inspect inference requests, rejecting a disallowed model. Malformed or unsupported restricted catalogs fail closed. Restricted WebSocket sessions close with code 1008 for invalid, unsupported or disallowed messages, and oversized messages close with code 1009.

## Group API

Set the client base URL to `http://127.0.0.1:8080/<group>/v1` and use the group's scoped MAG bearer key.

| Method and path relative to the group base | Models |
| --- | --- |
| `POST /responses` | ChatGPT and configured local chat models |
| `POST /chat/completions` | ChatGPT and configured local chat models |
| `POST /embeddings` | Configured embedding models |
| `POST /audio/transcriptions` | Configured transcription models |
| `GET /models` | Authorized chat models |
| `GET /models?type=all` | All authorized models |

Codex requests receive the native model catalog. OpenCode and other OpenAI-compatible clients receive the OpenAI model list. Use `type=all` to discover service models. The filter controls discovery. An authorized client can call an embedding or transcription model directly by ID.

MAG forwards native Codex Responses requests and adapts generic HTTP Responses requests for ChatGPT, including aggregating the provider's stream for non-streaming callers. The optional `responses_http_compat: true` still forces HTTP adaptation for a ChatGPT-only group and disables WebSocket upgrades there. Chat Completions requests for ChatGPT are translated to Responses. The adapter supports one choice, text, user image URLs, function tools and tool results, streaming, usage and output-token limits. Supported fields depend on the upstream. Clients send conversation history with each Chat Completions request.


## Native service API

Configure a group's `services` and call each service through
`/<group>/<service>/<path>` with a MAG bearer key. An API key inherits its
group's model and service permissions. A key-specific allowlist limits
discovery and requests to the intersection of its list and the group's
configuration. MAG attributes native traffic to the authenticated owner and
key, and reconciles asynchronous jobs when the submitting client is offline.
See [native service configuration](docs/services.md).

## Self-hosted inference

Use [the ChatGPT configuration](config.example.yaml), [the local-only example](examples/local.yaml) or [the mixed example](examples/mixed.yaml) as a starting point. Set each upstream's `base_url` to its API base, including any version prefix. Use the exact model ID the server accepts and record the capabilities and context limit verified for that model. A local-only group needs no ChatGPT sign-in. Start the upstream, validate the configuration, check availability with `mag status` and issue a key scoped to the group.

A mixed group requires a literal `models.only` list. IDs declared by a listed upstream route to that upstream. The remaining allowlisted IDs route to ChatGPT. Each local ID can have only one owning upstream within a group. Local requests do not create or change ChatGPT conversation bindings. The catalog combines configured local models and authorized ChatGPT model metadata. Local entries stay visible if an inference server is temporarily unavailable. `mag status --json` checks configured local IDs against each upstream's `/models` endpoint without adding discovered IDs to the group.

Groups with local upstreams use HTTP. MAG forwards local requests to the configured native API and supplies that upstream's credential. Set each model's `type` to `chat`, `embedding` or `transcription`. Existing chat entries may omit `type`. A chat model can declare `operations: [responses, chat_completions]` and add `responses_compact` when the upstream supports it. An omitted `operations` list enables all operations for the model type, including compact for chat. Embedding and transcription models use `embeddings` and `transcriptions` respectively. The legacy `wire_api: responses` setting can be omitted. Verify optional operations and capabilities with the actual upstream. Transcription uses multipart form data and returns the upstream's response format, including plain text when requested.

`mag status` checks each configured model against the upstream's `models` endpoint by default. When an upstream has separate catalogs, set `model_catalogs` on that upstream with a relative path for each model type. The path is relative to `base_url` and uses the same credential and proxy settings as the upstream. Types without an override continue to use `models`.

```yaml
model_catalogs:
  embedding: embeddings/models
  transcription: audio/transcriptions/models
```

### Secret inputs

| Purpose | Environment variable | File |
| --- | --- | --- |
| Upstream bearer credential | `api_key_env: MAG_UPSTREAM_PRIMARY_KEY` | `api_key_file: /run/secrets/inference-key` |
| Metrics bearer token | `bearer_token_env: MAG_METRICS_TOKEN` | `bearer_token_file: /run/secrets/mag-metrics-token` |
| ChatGPT sign-in import | `mag auth work --env MAG_CHATGPT_AUTH` | `mag auth work --file /path/to/auth.json` |
| Codex client key | `MAG_CLIENT_KEY` in the Codex environment | Codex's client-side secret storage |

Supply one source per credential. The configuration stores environment variable names and file paths. Set `unauthenticated: true` explicitly when an upstream needs no credential. Use HTTPS for authenticated upstreams over a network. `mag validate` checks configuration and secret references offline. Starting MAG requires any configured secret value to be present and valid. Restart MAG after changing the upstream or metrics secret. For `--env`, the variable must contain the same JSON accepted by `--file`. This is a one-time import into the existing credential store, where subsequent OAuth refreshes are persisted.

## Commands

| Command | Result |
| --- | --- |
| `mag validate` | Validate configuration without contacting the provider |
| `mag auth NAME --device` | Sign in with Codex device login |
| `mag auth NAME --web` | Sign in with Codex browser login |
| `mag auth NAME --file ./auth.json` | Import a copy of a managed Codex ChatGPT session |
| `mag auth NAME --env VARIABLE` | Import a managed Codex ChatGPT session from a named environment variable |
| `mag logout NAME` | Remove stored credentials, including for a name removed from configuration |
| `mag status [NAME] [--json]` | Show subscription usage, upstream availability and group readiness |
| `mag keys create --name NAME --group GROUP` | Issue a scoped client key and print its secret once |
| `mag keys import-litellm --file PATH --group GROUP` | Import scoped credentials from a verified LiteLLM snapshot |
| `mag keys list` | List key IDs, owner IDs, display names and scopes |
| `mag keys rotate ID` | Issue a replacement for the same owner and scopes |
| `mag keys revoke ID` | Remove a client key from the registry |
| `mag run` | Validate subscriptions and serve configured groups |
| `mag version` | Print version and revision |

The old `add`, `del`, `list`, positional `run NAME` and listener flags are removed. Declare the existing subscription name in YAML, set the server options there and use `mag run`. `logout` deletes stored credentials.

File import leaves the source unchanged. Import a session you control and stop other clients from refreshing the same session. Two independent applications rotating one refresh token can invalidate each other. Device and browser login invoke `codex login` in an isolated temporary home. API-key-only files and FedRAMP workspaces are unsupported.

While `mag run` is active, it renews subscription credentials in the background, including when no inference requests arrive. A token with two to three minutes remaining at startup is renewed promptly after the listener starts. Renewal is planned five minutes before expiry with up to 30 seconds of jitter. For newly issued short-lived tokens, the lead is capped at half their remaining lifetime. Requests still trigger renewal when a token has at most one minute remaining. Transient renewal failures retry with backoff from five seconds up to five minutes and honor the provider's `Retry-After` guidance. Renewal cannot recover revoked or invalid credentials. Stop MAG and sign in again for the affected subscription when that happens.

Keep the state directory writable and persistent so rotated credentials survive restarts. Background renewal runs only while MAG is running and depends on provider availability. Long outages, stale backups, revoked sessions or another client rotating the same session can require a new login. Separate groups sharing a subscription use the same credentials.

## Manage client keys

Use the same MAG release for the CLI and the server, with the same `MAG_HOME` and OS user. Stop MAG before replacing the server and CLI together during an upgrade. Create keys with the server running or stopped, even before signing in to ChatGPT. In this example, `adapter` is a configured group for an HTTP Responses gateway. Use the server's configuration when creating keys. Repeat `--group` to grant additional configured scopes.

```sh
mag --config ./config.yaml keys create --name "Responses gateway" --service --group adapter
mag --config ./config.yaml keys create --name "Operator" --group default
mag keys list
mag keys rotate ID
mag keys revoke ID
```

Creation prints JSON with the key ID, stable owner ID, display name, groups and secret. Capture the secret directly into protected storage. Listing returns metadata through the running service's private Unix socket or reads the registry file when the socket is unavailable. Use `keys rotate ID` to issue a replacement for the same owner and scopes. Install the replacement in the client, verify access and revoke the previous ID. If the previous key was compromised, revoke it as soon as the replacement is secured. If output fails after saving a key, inspect the list before retrying.

Use separate groups for people and production apps. Give each app an ordinary
stable owner, then issue additional credentials with `keys create --owner ID`.
Use `--model` and `--allow-service` to narrow each credential. The
`--service` flag remains available for legacy routing. For credential import,
owner mapping and preserving existing LiteLLM client URLs through the ingress,
see [MAG client keys and LiteLLM migration](docs/keys.md).

Conversation bindings use the URL group, authenticated owner ID and thread or session identifier. Display names may repeat. Replacement keys retain the owner's bindings. Keys issued before owner IDs were introduced still authenticate with their original scopes and start a per-key binding namespace. Issue separate owned keys for their users and revoke the legacy keys.

When MAG is running, revocation succeeds only after the server saves the denial and closes active requests and WebSockets for that key. This includes WebSockets waiting for another turn. If the CLI cannot confirm completion, retry with the same ID. If the service remains unavailable, stop MAG completely and retry offline before restarting it. Keys created while MAG is running work immediately, including after revoking the last key.

Revoking a MAG service key disconnects all traffic using that key. Revoke an individual employee's credential through the service that issued it.

The registry stores hashes in an owner-only file in the state directory. Use a private local filesystem with file locking and retain the state across restarts. Restoring an old registry can restore revoked grants. Key commands operate independently of subscription credentials.

## Connect Codex

For the `default` group, set the following in the Codex configuration, usually `~/.codex/config.toml`. Keep the top-level setting above tables and choose a model available to the subscription.

```toml
model_provider = "mag"

[model_providers.mag]
name = "MAG"
base_url = "http://127.0.0.1:8080/default/v1"
env_key = "MAG_CLIENT_KEY"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = true
```

For the `pool` group in the example, use `base_url = "http://127.0.0.1:8080/pool/v1"`. Other group names use the same `/<group>/v1` form. Supply the scoped key secret through `MAG_CLIENT_KEY` in the Codex environment. Start MAG before Codex.

### Subscription affinity and quota

MAG assigns new conversations round-robin among eligible subscriptions. Conversation bindings are scoped to the group and owner, persist across restarts, and use `thread-id` or `session-id`. When a request pairs a new identifier with an existing thread or standalone session binding, the new identifier can inherit that binding. Distinct threads sharing a session remain independently bound. Ambiguous session-only requests or conflicting identifiers return HTTP 409.

Requests without conversation identifiers are pinned to a subscription per API key and group. After the subscription rejects a request for quota, the next request can select an eligible replacement. Identified conversations retain their assigned subscription even when quota is exhausted. MAG returns the error on the current request and sends each request to at most one subscription.

On a pooled Codex WebSocket upgrade without identity headers, MAG reads the first text `response.create` frame and uses `client_metadata.thread_id` or `client_metadata.session_id` when supplied. The first frame has a five-second read deadline and a 64 MiB limit, followed by a separate five-second selection deadline.

The default quota policy reserves the last 10% of each window for existing assignments and rejects all GPT inference at 5% or less. MAG evaluates each applicable window independently and applies the strictest result. Local inference and discovery are independent of subscription quota. This example overrides the seven-day window.

```yaml
---

groups:
  work:
    subscriptions: [main, work]
    strategy: round-robin
    quota:
      defaults:
        stop_new_sessions_percent: 10
        reject_requests_percent: 5
      windows:
        7d:
          stop_new_sessions_percent: 20
          reject_requests_percent: 8
```

### Remote model discovery

For a group named `codex`, use one provider for the model IDs exposed by the group. The example uses a local model. Choose a default from your own catalog and supply the scoped key through `MAG_CLIENT_KEY`.

```toml
model = "local-instruct"
model_provider = "mag"

[model_providers.mag]
name = "MAG"
base_url = "http://127.0.0.1:8080/codex/v1"
model_catalog_url = "http://127.0.0.1:8080/codex/v1/models"
env_key = "MAG_CLIENT_KEY"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = false

[features]
api_key_model_discovery = true
```

Use a Codex Desktop or CLI build that supports remote catalog discovery. Remove any `model_catalog_json` override from the active configuration. Open a new conversation with the MAG provider and inspect the picker or `/model`. Catalog edits become visible on a successful client refresh. If a model is missing, check that the client loaded the intended provider and that its key is scoped to the catalog URL's group. Restart the client and open a fresh conversation when checking a provider change.

## Connect OpenCode

In OpenCode v2, configure an OpenAI-compatible custom provider with the same group base URL and a scoped `MAG_CLIENT_KEY` environment variable.

```json
{
  "model": "mag/gpt-6.3-astra",
  "providers": {
    "mag": {
      "package": "@opencode/ai/providers/openai-compatible",
      "settings": {
        "baseURL": "http://127.0.0.1:8080/default/v1",
        "apiKey": "{env:MAG_CLIENT_KEY}"
      },
      "discovery": {"format": "openai"},
      "models": {
        "gpt-6.3-astra": {}
      }
    }
  }
}
```

An explicit model entry makes the default available at startup while the gateway catalog loads. Choose a default from your group's catalog. See [OpenCode gateway model discovery](https://opencode.ai/docs/providers/#gateway-model-discovery).

## Docker Compose

Copy `compose.yml` and `config.example.yaml` into a private deployment directory, renaming the latter to `config.yaml`. Prepare an owner-only writable state directory. The image runs as UID and GID 65532 with a read-only root filesystem. Compose mounts the configuration read-only, stores credentials under `/data` and publishes `127.0.0.1:8080` on the host. A published release can be pinned with an image tag. For a local image, run `task docker:build` and set `image: mag:local` in the deployment copy.

```sh
sudo install -d -m 0700 -o 65532 -g 65532 ./data
docker compose pull
# Replace the source path with a dedicated Codex session.
sudo install -m 0600 -o 65532 -g 65532 /path/to/auth.json ./import-auth.json
docker compose run --rm -v "$PWD/import-auth.json:/auth.json:ro" mag auth main --file /auth.json
sudo rm ./import-auth.json
docker compose run --rm mag validate
docker compose run --rm -T mag keys create --name "Codex" --group default
docker compose up -d
docker compose logs -f
```

The temporary import contains credentials. Protect it and remove it after import. For device or browser login, use MAG and the official Codex CLI on the host with `MAG_HOME` pointing at the state directory and `MAG_CREDENTIAL_STORE=file`, then give the container user ownership.

To deploy with environment inputs, inject the upstream and metrics variables referenced by your configuration into the Compose process before starting it. The example forwards `MAG_UPSTREAM_PRIMARY_KEY`, `MAG_UPSTREAM_SECONDARY_KEY`, `MAG_METRICS_TOKEN` and `MAG_MONITORING_ADMIN_TOKEN`. Add any other configured variable names to the service's `environment` list. For a one-time ChatGPT import, inject `MAG_CHATGPT_AUTH` into the Compose process and run:

```sh
docker compose run --rm -e MAG_CHATGPT_AUTH mag auth main --env MAG_CHATGPT_AUTH
```

Use your configured subscription name in place of `main`. Remove the import variable from the invoking environment afterward. MAG stores refreshed credentials and the client key registry in the writable state directory. Apply environment-based secret rotation by recreating the Compose service with the new environment.

To list or revoke keys in a running Compose service, use the installed binary in the container.

```sh
docker compose exec -T mag /mag keys list
docker compose exec -T mag /mag keys revoke ID
```

For backup, stop MAG, save the whole data directory in encrypted storage with ownership and permissions, then restart it. For restore, stop every instance using those sessions before restoring. An old backup can contain a refresh token that has since rotated and require a new login.

## Monitoring

See [Prometheus metrics](docs/prometheus.md) for scrape configuration, available
metrics and PromQL examples for Grafana. Enable optional
[session history](docs/session-history.md) to retain session and token details
in SQLite and inspect them through the private admin API.

## Client authentication and storage

Every client request requires a scoped MAG key for its URL group. To upgrade an existing MAG configuration, remove the `server.auth` block and the old shared token from the service environment. Keep the existing state directory, subscription definitions and group names. Issue a new key with `mag keys create`, configure the client to use that key and change bare `/v1` URLs to `/default/v1`. Existing ChatGPT sign-ins continue to work. Scope a service key to its dedicated group.

The listener uses plaintext HTTP. Restrict network access and use a protected tunnel or TLS termination for remote clients.

`MAG_HOME` chooses the state directory. Otherwise MAG uses the user configuration directory. By default, Linux Secret Service stores an encryption key per subscription. On headless Linux, MAG falls back to owner-only files if Secret Service is unavailable; on a desktop, it reports an error instead. `MAG_CREDENTIAL_STORE=keyring` requires keyring storage. `MAG_CREDENTIAL_STORE=file` selects owner-only unencrypted files. The container selects file storage, so its persistent data directory contains unencrypted credentials. Use a private local filesystem with file locking and encrypted backups.

## Upgrade from v0.1.0

Stop MAG and the processes that can write its state. Back up the configuration and state, keep the same `MAG_HOME`, OS account, credential backend, group names and subscription names, and validate the existing configuration with the new binary. Upgrade the CLI and server together. Check existing key access and subscription readiness before enabling the new groups.

Existing keys retain their original scopes. Each pre-upgrade key starts a separate affinity namespace. Verify critical resumed conversations after upgrading because an older group-wide binding can be assigned anew. Replace old keys deliberately. New owner-scoped keys support rotation with affinity retention. The v0.1.0 binary rejects key registries containing the new owner fields, so an image-only downgrade can break key authorization after new keys have been issued. Keep downgrade state handling explicit and account for revocations and rotated credentials. An old key backup can restore revoked grants. An old OAuth credential backup can require a new ChatGPT sign-in.

The offline STP transfer command was removed. Use v0.1.0 to complete or recover an in-progress transfer before upgrading. Existing MAG sessions with completed transfers use the regular MAG state paths.

## Forwarding

For native Codex, MAG forwards Responses HTTP requests, Responses WebSocket upgrades, dedicated compaction and model discovery to the corresponding fixed ChatGPT routes. MAG replaces the client authorization with subscription authorization and removes proxy metadata. For local models, the group's model configuration selects the upstream and allowed operations before MAG contacts it. See [CONTRIBUTING.md](CONTRIBUTING.md) for synthetic verification and the limits of compatibility evidence.

## License

[Apache License 2.0](LICENSE)
