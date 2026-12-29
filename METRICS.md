# MAG metrics

MAG records inference aggregates under `MAG_HOME` in `usage-totals.json`. Back up this file with the MAG state while the server is stopped. Keep the same MAG state across restarts and upgrades to preserve totals. MAG uses a separate writer lock and commits each completed observation to disk. A terminated process can lose work that did not reach a terminal response or session teardown. Failed writes increment `mag_usage_persistence_errors_total` and emit a rate-limited diagnostic. Protect the file and backups as operational data.

Enable the private Prometheus listener separately from the inference listener.

```yaml
metrics:
  listen: "0.0.0.0:9090"
  bearer_token_env: MAG_METRICS_TOKEN
```

Scrape `GET /metrics` over the private network using the bearer token. A non-loopback listener requires an environment variable or a file containing at least 24 characters without whitespace. Configure `bearer_token_env` or `bearer_token_file`. Protect the configured secret and restart MAG after rotation. An explicit loopback address such as `127.0.0.1:9090` allows local scraping without a token. Keep the metrics port off public ingress. Omitting `metrics` leaves the listener and recurring subscription collection disabled.

## Inference

These metrics cover ChatGPT and self-hosted inference.

- `mag_key_requests_total` counts HTTP Responses and compact requests, and forwarded WebSocket `response.create` turns. The `outcome` label is `success`, `error` or `canceled`. The `transport` label is `http` or `websocket`.
- `mag_key_websocket_connections_total` counts WebSocket connection attempts separately. A successful connection records a client upgrade. That connection can contain zero or more turns.
- `mag_key_request_duration_seconds` and `mag_key_time_to_first_token_seconds` are histograms. First token time uses the first nonempty text, refusal, reasoning or tool-argument delta received from upstream. JSON responses and streams with no observed token have no first-token observation.
- `mag_key_tokens_total` uses provider-reported counters with `token_kind` values `input`, `cached_input`, `output` and `reasoning`. Cached input and reasoning are breakdowns of input and output respectively.
- `mag_key_usage_missing_total` records turns without reported token counts, including interrupted streams. Usage fields that the upstream omits produce no token sample. Observations parse JSON and events up to 1 MiB. Forwarded bytes are independent of this limit.

Each key series carries `key_id`, `key_alias`, `owner_id` and `identity` (`direct`, `service` or `legacy`). Inference series carry `model`, with `_unknown` when MAG cannot attribute an approved or reported model. MAG accepts request model labels only for configured upstream IDs and literal allowlist entries. Other rules use provider-reported model IDs when available. Use non-secret key display aliases. The matching `mag_owner_*` series sum the per-key series for each stable owner ID, including retired keys. Query one family for a given total. A service key counts its traffic at the MAG boundary. The service that issues individual credentials tracks their usage.

## Subscription usage

MAG seeds the cache from subscription startup validation and refreshes it at five-minute intervals. Each configured subscription has one worker regardless of group membership. The worker uses the subscription's existing provider and proxy settings. Scrapes read cached results. A failed poll retains the last valid snapshot and updates that alias's collection diagnostics.

The `chatgpt_*` metric names match the legacy usage exporter, with a `subscription` label. They cover plan, rate limits and reset windows (main, code review and additional limits), model availability, credits, reset credits and spend controls. Absent upstream fields are omitted. Use `chatgpt_usage_scrape_success`, `chatgpt_usage_scrape_duration_seconds`, `chatgpt_usage_last_success_timestamp_seconds` and `chatgpt_usage_scrape_errors_total` to distinguish fresh observations from stale data. Collection never exports subscription account IDs, user emails or credentials.

For a private Unix socket, precreate a directory owned by the MAG user with mode `0700` and configure an absolute socket path and a token source. This example uses a file.

```yaml
metrics:
  listen: "unix:///run/mag-metrics/mag.sock"
  bearer_token_file: /run/secrets/mag-metrics-token
```

MAG creates the socket with mode `0600`; a local `systemd-socket-proxyd` running as the same user can reach it. A bearer token remains mandatory. MAG holds a lock beside the socket while running, refuses active sockets and non-socket files, and removes a stale socket only after a refused connection. Preserve the private directory across restarts. Do not publish the proxy or metrics endpoint publicly.

## Session history and Grafana

Session history is optional. Add a `monitoring` block with `admin_token_env` or `admin_token_file` and configure `metrics.listen` to enable it. `monitoring.retention_days` defaults to `0`, which retains history indefinitely. The admin token must contain at least 24 characters without whitespace, must not start with `mag_` and must differ from the Prometheus bearer token when one is configured. Supply each secret from a protected environment or file, and restart MAG after rotation. The admin endpoints share the metrics listener; keep it on a private network or a protected tunnel. Neither token is a substitute for network isolation or TLS on an untrusted network.

MAG stores session metadata and usage in `usage-sessions.sqlite` under `MAG_HOME`. Retention is based on the last activity of a session, so active sessions are retained. `mag_session_persistence_errors_total` counts write or pruning failures for the current process. `mag_session_scrape_success` is 1 when the SQLite snapshot can be read and 0 on failure; other metrics remain available. The database and its backups contain sensitive operational metadata; restrict access and back up the state with MAG stopped. Session titles and other metadata can be sensitive even though the history is intended for operational use.

### Admin HTTP API

Use the bearer token configured in `monitoring` on the private metrics listener.

| Request | Result |
| --- | --- |
| `GET /admin/sessions` | List retained sessions and the total matching count. Filters are `key_id`, `group`, `model`, `search`, `since` and `until`. |
| `GET /admin/sessions/{id}` | Read one retained session, including per-model usage and diagnostic completeness. Use the opaque ID returned by the list. |
| `GET /admin/session-summary` | Summarize context diagnostics by key. Supports `key_id`, `group`, `model`, `since`, `until` and a token `threshold` (default 20,000). |

Time filters apply to the first observed generation of each session. Supply
RFC 3339 timestamps or Unix milliseconds. The lower bound is inclusive and
the upper bound is exclusive. For the list, set `limit` (1–200, default 50),
`offset` (default 0), `sort` (`last_activity`, `started`, `title`, `key_id`,
`first_input` or `total_tokens`) and `desc` (default true). Search matches the
session title.

MAG associates a chat with its authenticated key, URL group and client thread
ID, falling back to the client session ID when the thread ID is absent. Send a
stable thread ID for each distinct chat. MAG accepts an explicit title through
`X-Mag-Session-Title` or `client_metadata.thread_title`; otherwise it displays a
timestamp and part of the opaque ID. The local title header is removed before
forwarding. The history contains usage, numerical context estimates and
metadata. It discards request and response text and raw chat IDs. Retention
removes session detail and leaves lifetime Prometheus counters intact.

### Grafana setup

The dashboards in `examples/grafana` use a Prometheus data source and the [Grafana Infinity data source](https://grafana.com/docs/plugins/yesoreyeram-infinity-datasource/latest/). Import the JSON into an admin-only folder and select the corresponding data sources. Install Infinity on the Grafana server and configure its allowed host and separate admin bearer token. Set the dashboard’s Private MAG URL to the private metrics listener or its TLS terminator, without a trailing slash. Infinity's backend sends the token to MAG; do not put the token in the dashboard, URL, or a committed provisioning file. For example, inject the token into Grafana's process environment from a secret manager and use the following data source provisioning configuration:

```yaml
---

apiVersion: 1
datasources:
  - name: MAG admin
    uid: mag-admin
    type: yesoreyeram-infinity-datasource
    access: proxy
    jsonData:
      url: https://mag-private.example:9090
      auth_method: bearerToken
      allowedHosts:
        - https://mag-private.example:9090
    secureJsonData:
      bearerToken: ${MAG_ADMIN_TOKEN}
```

The URL above requires a private TLS terminator or tunnel: MAG's listener itself serves HTTP. Provision a separate Prometheus data source with its own scrape credentials. See [Infinity configuration](https://grafana.com/docs/plugins/yesoreyeram-infinity-datasource/latest/configure/) and [Grafana provisioning](https://grafana.com/docs/grafana/latest/administration/provisioning/) for the supported settings and secret interpolation. Restrict the secret injection, Grafana database, provisioning files and backups to administrators. The Infinity allowed-host list limits destinations; it does not authorize users.

Grafana folder permissions protect the dashboard, but are not a data-source security boundary. In Grafana Enterprise or Cloud, restrict the MAG admin data source's query permission to administrators and verify effective access. Grafana OSS does not provide equivalent data source permissions: use a separate Grafana organization containing only trusted administrators, or a separate Grafana instance, with no non-admin users or service accounts able to query the data source. Do not rely on hiding the dashboard or on Viewer roles. See [data source permissions](https://grafana.com/docs/grafana/latest/administration/data-source-management/data-source-permissions/) and [dashboard permissions](https://grafana.com/docs/grafana/latest/administration/user-management/manage-dashboard-permissions/). Test access with a non-admin account before connecting real data.

The overview uses key metrics directly. Unattributed counts cover forwarded generation without a usable chat ID, excluding warmups and compact requests. Unattributed requests and tokens are already part of key totals; display them separately, not as additional traffic. Provider cached input and reasoning are subsets of input and output. Missing usage is a count, not zero token usage. Query a single MAG instance or account for Prometheus replica labels when aggregating.

The sessions dashboard filters by key ID, group, model and Grafana's time range. It retrieves 50 sessions at a time; change the offset to inspect further pages. Select a session ID for its detail. The model-usage field contains a per-model breakdown. The warning and high thresholds default to 10,000 and 20,000 tokens and can be changed in the dashboard. The high-threshold share uses diagnosed sessions as its denominator; partial, continuation and unknown-start sessions are reported separately. Component values are estimates, not provider billing: service context is base, developer and tools, and MCP is a subset of tools. Initial input and usage are provider-reported when available; missing data is not zero. Cached-input share is unavailable if any request lacks an input or cached-input counter. A warmup does not by itself establish that the following request starts a new session.
