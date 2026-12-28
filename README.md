# Model Access Gateway

MAG exposes local OpenAI-compatible endpoints backed by named ChatGPT subscriptions. It manages sign-in, token refresh, subscription selection and conversation affinity. Codex controls the model, reasoning, tools, history and retries. The ChatGPT integration depends on the native Codex backend, which can change between client versions.

## Configure and run

Build with Go 1.27.5 and install the official Codex CLI for device or browser sign-in.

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

The configuration declares subscriptions and groups. Subscription names can contain letters, digits, underscores and hyphens, beginning with an alphanumeric character and limited to 64 characters. Group names use lowercase letters, digits and interior hyphens, up to 64 characters. Each group has unique subscription references and the `round-robin` strategy. Only `chatgpt` is supported.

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

For LiteLLM Responses clients, set `litellm_compat: true` on a dedicated group. MAG normalizes supported adapter inputs, requests a stream upstream and returns either incremental events or an aggregated JSON response according to the client request. This mode applies only to HTTP Responses and rejects WebSocket upgrades; other groups retain direct forwarding. Validate the integration and cancellation behavior before retiring an existing adapter.

## Commands and migration

| Command | Result |
| --- | --- |
| `mag validate` | Validate configuration without contacting the provider |
| `mag auth NAME --device` | Sign in with Codex device login |
| `mag auth NAME --web` | Sign in with Codex browser login |
| `mag auth NAME --file ./auth.json` | Import a copy of a managed Codex ChatGPT session |
| `mag logout NAME` | Remove stored credentials, including for a name removed from configuration |
| `mag status [NAME] [--json]` | Show subscription usage and group readiness |
| `mag keys create --name NAME --group GROUP` | Issue a scoped client key and print its secret once |
| `mag keys list` | List key IDs, owner IDs, display names and scopes |
| `mag keys rotate ID` | Issue a replacement for the same owner and scopes |
| `mag keys revoke ID` | Remove a client key from the registry |
| `mag run` | Validate subscriptions and serve configured groups |
| `mag migrate --stp-home PATH --mag-home PATH [--stp-alias NAME --mag-alias NAME] [--rollback]` | Transfer state between the previous installation and MAG while both are offline |
| `mag version` | Print version and revision |

The old `add`, `del`, `list`, positional `run NAME` and listener flags are removed. Declare the existing subscription name in YAML, set the server options there and use `mag run`. `logout` deletes stored credentials. See [Migrate legacy state](#migrate-legacy-state) to reuse existing sign-ins and conversation bindings.

File import leaves the source unchanged. Import a session you control and stop other clients from refreshing the same session. Two independent applications rotating one refresh token can invalidate each other. Device and browser login invoke `codex login` in an isolated temporary home. API-key-only files and FedRAMP workspaces are unsupported.

While `mag run` is active, it renews subscription credentials in the background, including when no inference requests arrive. A token with two to three minutes remaining at startup is renewed promptly after the listener starts. Renewal is planned five minutes before expiry with up to 30 seconds of jitter. For newly issued short-lived tokens, the lead is capped at half their remaining lifetime. Requests still trigger renewal when a token has at most one minute remaining. Transient renewal failures retry with backoff from five seconds up to five minutes and honor the provider's `Retry-After` guidance. Renewal cannot recover revoked or invalid credentials. Stop MAG and sign in again for the affected subscription when that happens.

Keep the state directory writable and persistent so rotated credentials survive restarts. Background renewal runs only while MAG is running and depends on provider availability. Long outages, stale backups, revoked sessions or another client rotating the same session can require a new login. Separate groups sharing a subscription use the same credentials.

## Manage client keys

Use the same MAG release for the CLI and the server, with the same `MAG_HOME` and OS user. Stop MAG before replacing the server and CLI together during an upgrade. Create keys with the server running or stopped, even before signing in to ChatGPT. Use the server's configuration when creating keys. Repeat `--group` to grant additional configured scopes.

```sh
mag --config ./config.yaml keys create --name "LiteLLM service" --service --group litellm
mag --config ./config.yaml keys create --name "Operator" --group default
mag keys list
mag keys rotate ID
mag keys revoke ID
```

Creation prints JSON with the key ID, stable owner ID, display name, groups and secret. Capture the secret directly into protected storage. Listing returns metadata through the running service's private Unix socket or reads the registry file when the socket is unavailable. Use `keys rotate ID` to issue a replacement for the same owner and scopes. Install the replacement in the client, verify access and revoke the previous ID. If the previous key was compromised, revoke it as soon as the replacement is secured. If output fails after saving a key, inspect the list before retrying.

Conversation bindings use the URL group, authenticated owner ID and thread or session identifier. Display names may repeat. Replacement keys retain the owner's bindings. Keys issued before owner IDs were introduced still authenticate with their original scopes and start a per-key binding namespace. Issue separate owned keys for their users and revoke the legacy keys.

When MAG is running, revocation succeeds only after the server saves the denial and closes active requests and WebSockets for that key. This includes WebSockets waiting for another turn. If the CLI cannot confirm completion, retry with the same ID. If the service remains unavailable, stop MAG completely and retry offline before restarting it. Keys created while MAG is running work immediately, including after revoking the last key.

Revoking a MAG service key disconnects all traffic using that key. Revoke an individual employee's LiteLLM Virtual Key in LiteLLM.

The registry stores hashes in an owner-only file in the state directory. Use a private local filesystem with file locking and retain the state across restarts. Restoring an old registry can restore revoked grants. Key commands operate independently of subscription credentials.

## Migrate legacy state

1. Stop the previous gateway and MAG, including any service or container that can restart them. Wait for in-flight requests and token refresh to finish. Stop every command that can write state, including `auth`, `logout` and `status`. Stop other clients sharing a copy of the same refresh token. Keep both services stopped until the command reports completion.
2. Back up the previous gateway configuration and full state directory with ownership and permissions in encrypted storage. For keyring accounts, also back up the corresponding `stp` entries using your keyring's protected backup procedure. Keep the backup private and use the same OS user and unlocked keyring for migration.
3. Use the exact absolute state paths seen by the binaries. The initial MAG directory must be unused, and its parent must exist. Use private state directories on local filesystems that support advisory locks and atomic path exchange, such as APFS or ext4. Run the command from the OS environment where those state paths and, if applicable, the keyring are available.

   ```sh
   mag migrate --stp-home /absolute/path/to/legacy-state --mag-home /absolute/path/to/mag \
  --stp-alias main --mag-alias wrk01
   ```

4. Use the resulting subscription aliases in the MAG configuration and keep the `default` group for direct clients. A rename is optional. Omit both alias flags to keep all subscription names on the initial transfer. Update `STP_*` environment settings to their `MAG_*` equivalents and point `MAG_HOME` at the destination. Remove the old listener token configuration.
5. Issue a direct key for each authorized owner in `default`. For an existing LiteLLM group moving from the previous gateway's `default` URL group, issue one scoped service key with `mag keys create --name "LiteLLM service" --service --group litellm --legacy-group default`. The legacy group option grants this service owner access to the old conversation binding namespace. Use that option only for the existing integration trusted to resume those conversations. Run `mag status`, start `mag run`, then verify direct access and resume a known conversation through the service route.

The command transfers named credentials and persistent bindings offline. It preserves existing file or keyring storage per subscription and verifies staged credentials before publishing them and retiring old entries. It refuses live account locks and conflicting destination state. The retired root keeps its lock directory and a small file at `credentials` that prevents the old service from opening the store. Keep both roots and their `.mag-transfer.*` files for restart recovery and rollback.

If the command fails or is interrupted, keep both services stopped. Resolve the reported error and repeat the same command with the same roots and direction. An interrupted migration can temporarily fence both roots. A completed command can be repeated after MAG has refreshed credentials without reverting them.

### Roll back to the previous installation

Stop MAG and disable automatic restarts. Wait for in-flight requests and renewal to finish, and stop all state-writing CLI commands. Keep the previous gateway stopped and take a protected backup of the current MAG state and keyring entries. Run the same command with `--rollback`.

```sh
mag migrate --stp-home /absolute/path/to/legacy-state --mag-home /absolute/path/to/mag --rollback
```

Rollback uses the journal to restore the original subscription alias and publishes current MAG credentials and bindings to the previous installation, including tokens rotated since cutover. Owner-scoped MAG bindings stay isolated from the legacy group namespace. MAG client grants stay in `MAG_HOME`. Use the original gateway binary and configuration, set `STP_HOME` to the legacy state root, and check `stp status` before restarting. A pre-migration backup may contain a refresh token that has already rotated. Recover an interrupted rollback by rerunning the rollback command against the same roots.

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

Multi-subscription HTTP inference requires a `thread-id` or `session-id` header. On a native WebSocket upgrade without either header, MAG can read the first text `response.create` frame and select using its `client_metadata.thread_id` or `client_metadata.session_id`. The first frame has a five-second read deadline and a 64 MiB limit. Subscription selection after that frame has a separate five-second deadline. A failed deferred selection closes the WebSocket. MAG assigns new conversations round-robin among available subscriptions and persists their bindings by group. When a request pairs a new identifier with an existing thread or standalone session binding, the new identifier can inherit that binding. Distinct threads sharing a session remain independently bound. A session-only request associated with multiple threads returns HTTP 409 because its binding is ambiguous. Pairing independently bound identifiers that disagree also returns 409.

Bindings survive restart when the state directory is preserved. A bound subscription that is unavailable is not silently replaced. Removing it from the group or replacing its account can cause a conflict. Pre-release untyped affinity records cannot be safely reconciled with the current typed identifiers and also cause a conflict. The model catalog can be requested without an identifier. These guarantees depend on stable client identifiers and preserved state. Separate groups can share subscriptions.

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

The temporary import contains credentials. Protect it and remove it after import. For device or browser login, use MAG and the official Codex CLI on the host with `MAG_HOME` pointing at the state directory and `MAG_CREDENTIAL_STORE=file`, then give the container user ownership. To reuse legacy state, follow [Migrate legacy state](#migrate-legacy-state) before starting MAG.

To list or revoke keys in a running Compose service, use the installed binary in the container.

```sh
docker compose exec -T mag /mag keys list
docker compose exec -T mag /mag keys revoke ID
```

For backup, stop MAG, save the whole data directory in encrypted storage with ownership and permissions, then restart it. For restore, stop every instance using those sessions before restoring. An old backup can contain a refresh token that has since rotated and require a new login.

## Client authentication and storage

Every client request requires a scoped MAG key for its URL group. To upgrade an existing MAG configuration, remove the `server.auth` block and the old shared token from the service environment. Keep the existing state directory, subscription definitions and group names. Issue a new key with `mag keys create`, configure the client to use that key and change bare `/v1` URLs to `/default/v1`. Existing ChatGPT sign-ins continue to work. A separate LiteLLM service key should be scoped to its own configured group.

The listener uses plaintext HTTP. Restrict network access and use a protected tunnel or TLS termination for remote clients.

`MAG_HOME` chooses the state directory. Otherwise MAG uses the user configuration directory. By default, macOS Keychain or Linux Secret Service stores an encryption key per subscription. `MAG_CREDENTIAL_STORE=keyring` requires keyring storage. `MAG_CREDENTIAL_STORE=file` selects owner-only unencrypted files. The container selects file storage, so its persistent data directory contains unencrypted credentials. Use a private local filesystem with file locking and encrypted backups.

## Forwarding

MAG forwards POST `/<group>/v1/responses`, GET `/<group>/v1/responses` WebSocket upgrades, POST `/<group>/v1/responses/compact` and GET `/<group>/v1/models` to the corresponding fixed ChatGPT Codex backend routes. It supplies subscription authorization and removes local credentials and proxy metadata. Generation requests are not replayed after an upstream failure. See [CONTRIBUTING.md](CONTRIBUTING.md) for synthetic verification and the limits of compatibility evidence.

## License

[Apache License 2.0](LICENSE)
