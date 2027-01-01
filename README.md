# Model Access Gateway

MAG serves chat, embeddings and speech-to-text through group-scoped OpenAI-compatible endpoints and proxies native APIs such as MinerU, GLiNER, pyannote and video services. Groups can combine ChatGPT subscriptions with self-hosted inference servers. MAG manages ChatGPT sign-in, token refresh, subscription selection and conversation affinity. The ChatGPT integration depends on the native Codex backend, which can change between client versions.

## Configure and run

MAG supports Linux on amd64 and arm64. Build with Go 1.27.5 and install the official Codex CLI for device or browser sign-in.

```sh
go install ./cmd/mag
cp config.example.yaml config.yaml
export MAG_CONFIG_PATH="$PWD/config.yaml"
mag validate
mag auth main --device
mag users create --name operator --groups-only default
mag keys create --name "Codex" --user operator
mag status
mag run
```

Store the generated key secret for the Codex provider and use the explicit `/default/v1` URL shown in [Connect Codex](#connect-codex).

The example listens on `0.0.0.0` for container use. Change `server.host` to `127.0.0.1` for a native installation unless network access is intended. Set `MAG_CONFIG_PATH` to a YAML file path or set `MAG_CONFIG_BSF` to the YAML contents encoded as standard Base64. A nonempty `MAG_CONFIG_BSF` and a set `MAG_CONFIG_PATH` cause an error. If `MAG_CONFIG_PATH` is unset and `MAG_CONFIG_BSF` is unset or empty, MAG reads `/config.yml`. `mag validate` checks either source offline without opening the credential store.

Migrate from `MAG_CONFIG` or `--config PATH` by setting `MAG_CONFIG_PATH` to the same file path. Container deployments that mount `/config.yaml` can mount `/config.yml` instead or explicitly set `MAG_CONFIG_PATH=/config.yaml`.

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

If a group cannot serve Responses Lite for a subscription model, add the exact model slug to the group's `disable_responses_lite_for` list, for example `disable_responses_lite_for: [gpt-6.2-sol]`. MAG advertises `use_responses_lite: false` for those entries in that group's Codex catalog. Other entries retain the upstream metadata.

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
| `mag users create --name NAME` | Create a user with optional permission filters |
| `mag users list`, `mag users info NAME [--period PERIOD] [--json]` | List users or inspect identity and usage |
| `mag users update NAME [--name NAME]`, `mag users delete NAME` | Update or delete a user and revoke its keys |
| `mag keys create --name NAME --user USER` | Issue a client key and print its secret once |
| `mag keys list [--user USER]`, `mag keys info ID [--period PERIOD] [--json]` | List or inspect keys and usage |
| `mag keys update ID` | Update a key name or permission filters |
| `mag limits set`, `mag limits list`, `mag limits remove ID` | Manage usage budgets and concurrency limits |
| `mag limits release JOB_ID` | Release an internal job reservation |
| `mag keys rotate ID` | Issue a replacement for the same owner and scopes |
| `mag keys revoke ID` | Remove a client key from the registry |
| `mag run` | Validate subscriptions and serve configured groups |
| `mag version` | Print version and revision |

The old `add`, `del`, `list`, positional `run NAME` and listener flags are removed. Declare the existing subscription name in YAML, set the server options there and use `mag run`. `logout` deletes stored credentials.

File import leaves the source unchanged. Import a session you control and stop other clients from refreshing the same session. Two independent applications rotating one refresh token can invalidate each other. Device and browser login invoke `codex login` in an isolated temporary home. API-key-only files and FedRAMP workspaces are unsupported.

While `mag run` is active, it renews subscription credentials in the background, including when no inference requests arrive. A token with two to three minutes remaining at startup is renewed promptly after the listener starts. Renewal is planned five minutes before expiry with up to 30 seconds of jitter. For newly issued short-lived tokens, the lead is capped at half their remaining lifetime. Requests still trigger renewal when a token has at most one minute remaining. HTTP 429 publishes a shared retry deadline, honoring `Retry-After` with a minimum five-second delay. An ambiguous exchange is not replayed; see [OAuth recovery](docs/operations.md#oauth-recovery). Renewal cannot recover revoked or invalid credentials. Stop MAG and sign in again for the affected subscription when that happens.

Keep the state directory writable and persistent so rotated credentials survive restarts. Background renewal runs only while MAG is running and depends on provider availability. Long outages, stale backups, revoked sessions or another client rotating the same session can require a new login. Separate groups sharing a subscription use the same credentials.

## Manage client keys

Use a CLI release compatible with the server and point both at the same database. For standalone SQLite, use the same `MAG_HOME` and OS user. For PostgreSQL, supply the same `MAG_DATABASE_URL` and encryption configuration to every CLI and replica. Create a user before issuing a key, even before signing in to ChatGPT:

```sh
mag users create --name operator --groups-only default
mag keys create --name "Codex" --user operator
mag keys list --user operator
mag keys rotate KEY_ID
mag keys revoke KEY_ID
```

Creation prints the secret once; capture it directly in protected storage. Rotation preserves permissions, expiration, conversation bindings and the shared key budget. Install and verify the replacement before revoking the old key. Deleting a user revokes its keys and preserves its history and reserved username. User and key permissions intersect with gateway policies. See [users, keys and usage limits](docs/keys.md) for filters, accounting and recovery.

Revocation denies subsequent requests using the key. Replicas periodically check revocations and close active requests and WebSockets once observed; database failures can delay that cutoff. Protect the database and backups; restoring old state can restore revoked grants.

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

Copy `compose.yml` and `config.example.yaml` into a private deployment directory, renaming the latter to `config.yaml`. Unset any native `MAG_CONFIG_PATH` before using the default Compose mount. Prepare an owner-only writable state directory. The image runs as UID and GID 65532 with a read-only root filesystem. Compose mounts the configuration read-only at `/config.yml`, stores credentials under `/data` and publishes `127.0.0.1:8080` on the host. A published release can be pinned with an image tag. For a local image, run `task docker:build` and set `image: mag:local` in the deployment copy.

```sh
sudo install -d -m 0700 -o 65532 -g 65532 ./data
docker compose pull
# Replace the source path with a dedicated Codex session.
sudo install -m 0600 -o 65532 -g 65532 /path/to/auth.json ./import-auth.json
docker compose run --rm -v "$PWD/import-auth.json:/auth.json:ro" mag auth main --file /auth.json
sudo rm ./import-auth.json
docker compose run --rm mag validate
docker compose run --rm -T mag users create --name operator --groups-only default
docker compose run --rm -T mag keys create --name "Codex" --user operator
docker compose up -d
docker compose logs -f
```

Open Bash in the running container with `docker compose exec mag bash` or `docker exec -it <container> bash`.

For an environment-only deployment, remove the config bind mount from your Compose file, leave `MAG_CONFIG_PATH` unset, and export `MAG_CONFIG_BSF` before running Compose. For example, encode a local file with `export MAG_CONFIG_BSF="$(base64 < config.yaml | tr -d '\n')"`.

The temporary import contains credentials. Protect it and remove it after import. For device or browser login, use MAG and the official Codex CLI on the host with `MAG_HOME` pointing at the same database directory, then give the container user ownership.

To deploy with environment inputs, inject the upstream and metrics variables referenced by your configuration into the Compose process before starting it. The example forwards `MAG_UPSTREAM_PRIMARY_KEY`, `MAG_UPSTREAM_SECONDARY_KEY`, `MAG_METRICS_TOKEN` and `MAG_MONITORING_ADMIN_TOKEN`. Add any other configured variable names to the service's `environment` list. For a one-time ChatGPT import, inject `MAG_CHATGPT_AUTH` into the Compose process and run:

```sh
docker compose run --rm -e MAG_CHATGPT_AUTH mag auth main --env MAG_CHATGPT_AUTH
```

Use your configured subscription name in place of `main`. Remove the import variable from the invoking environment afterward. MAG stores refreshed credentials and client keys in the database. Apply environment-based secret rotation by recreating the Compose service with the new environment.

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
in the configured database and inspect them through the private admin API.

## Client authentication and storage

Every group API request requires a scoped MAG key. The unauthenticated `GET` and `HEAD /readyz` endpoint checks database connectivity and returns 503 during drain or database failure. The listener uses plaintext HTTP; restrict network access and use TLS termination for remote clients.

By default MAG stores state in `MAG_HOME/mag.db` (or the user configuration directory when `MAG_HOME` is unset). Set `MAG_DATABASE_URL` to a PostgreSQL URL for a shared database and active-active replicas. `MAG_ENCRYPTION_KEY`, when set, must be standard base64 encoding of exactly 32 bytes; MAG uses AES-GCM to encrypt OAuth state. Without it OAuth state is unencrypted. All processes using a database must use the same encryption mode and key. Startup fails on a mismatch. Protect the database, connection URL, key and backups. See [operations](docs/operations.md) for deployment, recovery and upgrades.

The upgrade from v0.8.0 requires a coordinated stop of all replicas and administrative CLI processes before migration. Existing database identities and credentials migrate; earlier file-based state does not. See [upgrade and recovery](docs/operations.md#upgrading-from-v080) before starting.

## Forwarding

For native Codex, MAG forwards Responses HTTP requests, Responses WebSocket upgrades, dedicated compaction and model discovery to the corresponding fixed ChatGPT routes. MAG replaces the client authorization with subscription authorization and removes proxy metadata. For local models, the group's model configuration selects the upstream and allowed operations before MAG contacts it. See [CONTRIBUTING.md](CONTRIBUTING.md) for synthetic verification and the limits of compatibility evidence.

## License

[Apache License 2.0](LICENSE)
