# Subscription Transparent Proxy

STP exposes local OpenAI-compatible endpoints backed by named ChatGPT subscriptions. It manages sign-in, token refresh, subscription selection and conversation affinity. Codex controls the model, reasoning, tools, history and retries. The ChatGPT integration depends on the native Codex backend, which can change between client versions.

## Configure and run

Build with Go 1.27.5 and install the official Codex CLI for device or browser sign-in.

```sh
go install ./cmd/stp
cp config.example.yaml config.yaml
stp validate
stp auth main --device
stp status
stp run
```

The example listens on `0.0.0.0` for container use. Change `server.host` to `127.0.0.1` for a native installation unless network access is intended. STP selects the configuration from `--config PATH`, then `STP_CONFIG`, then `./config.yaml`. `validate` checks the file offline without opening the credential store.

The configuration declares subscriptions and groups. Subscription names can contain letters, digits, underscores and hyphens, beginning with an alphanumeric character and limited to 64 characters. Group names use lowercase letters, digits and interior hyphens, up to 64 characters. Each group has unique subscription references and the `round-robin` strategy. Only `chatgpt` is supported.

```yaml
---

server:
  host: 127.0.0.1
  port: 8080
  auth:
    enabled: true
    api_key_env: STP_API_KEY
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

`models` must contain exactly one of `only` and `deny`. The two rules are mutually exclusive. Omitting `models` allows all models. Literals match the entire model name exactly. Regex entries use Go RE2 syntax and also match the entire name, so `o[0-9]+` matches `o12` and does not match `prefix-o12`. Empty entries, duplicates, invalid expressions and expressions that match an empty string are rejected, with universal patterns such as `.*` permitted. Model restrictions inspect inference requests and reject a disallowed model. Restricted WebSocket sessions close with code 1008 for invalid, unsupported or disallowed messages, and oversized messages close with code 1009.

## Commands and migration

| Command | Result |
| --- | --- |
| `stp validate` | Validate configuration without contacting the provider |
| `stp auth NAME --device` | Sign in with Codex device login |
| `stp auth NAME --web` | Sign in with Codex browser login |
| `stp auth NAME --file ./auth.json` | Import a copy of a managed Codex ChatGPT session |
| `stp logout NAME` | Remove stored credentials, including for a name removed from configuration |
| `stp status [NAME] [--json]` | Show subscription usage and group readiness |
| `stp run` | Validate subscriptions and serve configured groups |
| `stp version` | Print version and revision |

The old `add`, `del`, `list`, positional `run NAME` and listener flags are removed. Declare the existing subscription name in YAML, set the server options there and use `stp run`. Existing credentials under the same `STP_HOME` and subscription name remain available. Stop the old server before migration. `logout` deletes credentials, so use it only when they are no longer needed. Back up the entire state directory securely before changing a deployment.

File import leaves the source unchanged. Import a session you control and stop other clients from refreshing the same session. Two independent applications rotating one refresh token can invalidate each other. Device and browser login invoke `codex login` in an isolated temporary home. API-key-only files and FedRAMP workspaces are unsupported.

While `stp run` is active, it renews subscription credentials in the background, including when no inference requests arrive. A token with two to three minutes remaining at startup is renewed promptly after the listener starts. Renewal is planned five minutes before expiry with up to 30 seconds of jitter. For newly issued short-lived tokens, the lead is capped at half their remaining lifetime. Requests still trigger renewal when a token has at most one minute remaining. Transient renewal failures retry with backoff from five seconds up to five minutes and honor the provider's `Retry-After` guidance. Renewal cannot recover revoked or invalid credentials. Stop STP and sign in again for the affected subscription when that happens.

Keep the state directory writable and persistent so rotated credentials survive restarts. Background renewal runs only while STP is running and depends on provider availability. Long outages, stale backups, revoked sessions or another client rotating the same session can require a new login. Separate groups sharing a subscription use the same credentials.

## Connect Codex

For the `default` group, set the following in the Codex configuration, usually `~/.codex/config.toml`. Keep the top-level setting above tables and choose a model available to the subscription.

```toml
model_provider = "stp"

[model_providers.stp]
name = "STP"
base_url = "http://127.0.0.1:8080/v1"
wire_api = "responses"
requires_openai_auth = false
supports_websockets = true
```

For the `pool` group in the example, use `base_url = "http://127.0.0.1:8080/pool/v1"`. Other group names use the same `/<group>/v1` form. Start STP before Codex.

Multi-subscription groups require a `thread-id` or `session-id` header for inference requests. STP assigns new conversations round-robin among available subscriptions and persists their bindings by group. When a request pairs a new identifier with an existing thread or standalone session binding, the new identifier can inherit that binding. Distinct threads sharing a session remain independently bound. A session-only request associated with multiple threads returns HTTP 409 because its binding is ambiguous. Pairing independently bound identifiers that disagree also returns 409.

Bindings survive restart when the state directory is preserved. A bound subscription that is unavailable is not silently replaced. Removing it from the group or replacing its account can cause a conflict. Pre-release untyped affinity records cannot be safely reconciled with the current typed identifiers and also cause a conflict. The model catalog can be requested without an identifier. These guarantees depend on stable client identifiers and preserved state. Separate groups can share subscriptions.

## Docker Compose

Copy `compose.yml` and `config.example.yaml` into a private deployment directory, renaming the latter to `config.yaml`. Prepare an owner-only writable state directory. The image runs as UID and GID 65532 with a read-only root filesystem. Compose mounts the configuration read-only, stores credentials under `/data` and publishes `127.0.0.1:8080` on the host. A published release can be pinned with an image tag. For a local image, run `task docker:build` and set `image: stp:local` in the deployment copy.

```sh
sudo install -d -m 0700 -o 65532 -g 65532 ./data
docker compose pull
# Replace the source path with a dedicated Codex session.
sudo install -m 0600 -o 65532 -g 65532 /path/to/auth.json ./import-auth.json
docker compose run --rm -v "$PWD/import-auth.json:/auth.json:ro" stp auth main --file /auth.json
sudo rm ./import-auth.json
docker compose run --rm stp validate
docker compose up -d
docker compose logs -f
```

The temporary import contains credentials. Protect it and remove it after import. For device or browser login, use STP and the official Codex CLI on the host with `STP_HOME` pointing at the state directory and `STP_CREDENTIAL_STORE=file`, then give the container user ownership. For an existing installation, retain the data directory and declare the same subscription names in `config.yaml`.

For backup, stop STP, save the whole data directory in encrypted storage with ownership and permissions, then restart it. For restore, stop every instance using those sessions before restoring. An old backup can contain a refresh token that has since rotated and require a new login.

## Client authentication and storage

Client authentication is disabled by default. Any process that can reach the listener can consume configured subscriptions. Enable `server.auth.enabled` and provide the nonempty token in the environment variable named by `api_key_env`. Supply the same token to Codex through its secret manager and add `env_key = "STP_API_KEY"` under the provider. The listener uses plaintext HTTP. Restrict network access and use a protected tunnel or TLS termination for remote clients.

`STP_HOME` chooses the state directory. Otherwise STP uses the user configuration directory. By default, macOS Keychain or Linux Secret Service stores an encryption key per subscription. `STP_CREDENTIAL_STORE=keyring` requires keyring storage. `STP_CREDENTIAL_STORE=file` selects owner-only unencrypted files. The container selects file storage, so its persistent data directory contains unencrypted credentials. Use a private local filesystem with file locking and encrypted backups.

## Forwarding

STP forwards POST `/v1/responses`, GET `/v1/responses` WebSocket upgrades, POST `/v1/responses/compact` and GET `/v1/models` to the corresponding fixed ChatGPT Codex backend routes. Prefix the path with a group name when selecting a non-default group. It supplies subscription authorization and removes local credentials and proxy metadata. Generation requests are not replayed after an upstream failure. See [CONTRIBUTING.md](CONTRIBUTING.md) for synthetic verification and the limits of compatibility evidence.

## License

[Apache License 2.0](LICENSE)
