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

Each key series carries `key_id`, `key_alias`, `owner_id` and `identity` (`direct`, `service` or `legacy`). Inference series carry `model`, with `_unknown` when MAG cannot attribute an approved or reported model. MAG accepts request model labels only for configured upstream IDs and literal allowlist entries. Other rules use provider-reported model IDs when available. Use non-secret key display aliases. The matching `mag_owner_*` series sum the per-key series for each stable owner ID, including retired keys. Query one family for a given total. A LiteLLM service key counts its traffic at the MAG boundary. Individual virtual-key usage belongs in LiteLLM.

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
