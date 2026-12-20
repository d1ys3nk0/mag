# Subscription Transparent Proxy

STP lets Codex use a named ChatGPT subscription through a local endpoint. It manages sign-in and token refresh while Codex controls the model, reasoning, tools, history and retries. STP is an independent project. Its ChatGPT integration depends on the native Codex backend, which can change between client versions.

## Quick start

Build from this checkout with Go 1.27.5. Install the official Codex CLI for device or browser sign-in.

```sh
go install ./cmd/stp
stp add main -p chatgpt
stp auth main --device
stp status main
stp run main
```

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

Start Codex in another terminal. Keep STP running in the foreground. Stop it with Ctrl+C.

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
