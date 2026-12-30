# MAG Prometheus metrics

MAG serves `GET /metrics` on a dedicated HTTP listener. Prometheus scrapes
this endpoint, and Grafana queries Prometheus.

## Configure MAG and Prometheus

Add this configuration to MAG and restart it. Mount the token file so the MAG
process can read it. Use a token of at least 24 characters without whitespace.

```yaml
---

metrics:
  listen: "0.0.0.0:9090"
  bearer_token_file: /run/secrets/mag-metrics-token
```

You can use `bearer_token_env: MAG_METRICS_TOKEN` instead of a file. Restart MAG
after rotating the token. Keep the listener off public ingress. Use TLS
termination or a protected tunnel if the scrape crosses an untrusted network.
An explicit loopback address such as `127.0.0.1:9090` allows tokenless scraping
from the same host and network namespace. Omitting `metrics` disables the
listener and recurring subscription collection.

Add a job under `scrape_configs` in Prometheus. Replace `mag:9090` with the
private address reachable from the Prometheus server. Mount the same token into
the Prometheus process at the configured path. For a tokenless loopback
listener, use the loopback target and omit `authorization`. For a TLS
terminator, use its address and set `scheme: https`.
[Prometheus scrape configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#scrape_config)

```yaml
---

scrape_configs:
  - job_name: mag
    metrics_path: /metrics
    authorization:
      type: Bearer
      credentials_file: /run/secrets/mag-metrics-token
    static_configs:
      - targets: ["mag:9090"]
```

Reload Prometheus, find the MAG target on its Targets page, and query
`up{job="mag"}`. A value of 1 confirms a successful scrape. Query
`mag_usage_persistence_errors_total{job="mag"}` to confirm that MAG's own
metrics are present, even before any inference traffic.
[Prometheus target health](https://prometheus.io/docs/concepts/jobs_instances/)

### Unix socket

For a private Unix socket, precreate a directory owned by the MAG user with
mode `0700`. Use an absolute path and a bearer token source.

```yaml
---

metrics:
  listen: "unix:///run/mag-metrics/mag.sock"
  bearer_token_file: /run/secrets/mag-metrics-token
```

MAG creates the socket with mode `0600`. To scrape it with Prometheus, use a
private HTTP proxy such as `systemd-socket-proxyd` running as the same user.
Use the proxy address as the scrape target and supply the bearer token. MAG
locks the socket path while running, refuses active sockets and non-socket
files, and removes stale sockets after a refused connection.

## Gateway requests

These metrics cover ChatGPT, self-hosted inference and native services. Each `mag_key_*`
family in this table has a matching `mag_owner_*` family with the same suffix.

| Metric | Type | Meaning |
| --- | --- | --- |
| `mag_key_requests_total` | Counter | Authenticated HTTP operations and WebSocket application events. |
| `mag_key_websocket_connections_total` | Counter | WebSocket connection attempts. A successful upgrade can carry zero or more turns. |
| `mag_key_request_duration_seconds` | Histogram | Observed request duration in seconds. |
| `mag_key_time_to_first_token_seconds` | Histogram | Time to the first nonempty text, refusal, reasoning or tool-argument delta from upstream. JSON responses and streams with no observed token contribute no observation. |
| `mag_key_tokens_total` | Counter | Provider-reported tokens by `token_kind`. |
| `mag_key_usage_missing_total` | Counter | Requests with missing usage and no token counts, including interrupted generation streams. |
| `mag_key_request_bytes_total` | Counter | Observed payload bytes by `direction` (`input` or `output`). |
| `mag_key_consumption_total` | Counter | Observed synchronous consumption by `unit`, such as `texts` or `audio_seconds`. |
| `mag_key_consumption_unknown_total` | Counter | Requests missing an expected measurement by `unit`. |

All rows carry `owner_id`, `identity` (`direct`, `service` or `legacy`) and
`outcome` (for example `success`, `denied`, `error` or `canceled`). The key
families also carry `key_id` and `key_alias`. New usage from keys issued
without owner IDs uses a synthetic owner ID derived from that key ID. Use non-secret display aliases. Owner families sum
keys with a stable owner ID, including retired keys. Choose one family when
calculating a total. Service-key metrics cover traffic at the MAG boundary.
The service that issues individual credentials tracks their usage.

New request rows carry `group`, `operation`, `status`, and `transport`
(`http` or `websocket`). Use `status="0"` for operations without an HTTP
response code, such as a WebSocket turn. Native requests carry `service`.
Inference rows use configured upstream IDs and literal allowlists as request
model labels, provider-reported model IDs when available and `_unknown` when
attribution is unavailable. Requests that fail authentication have no
attributed identity. HTTP byte counters cover body bytes MAG reads and writes,
including partial transfers. WebSocket byte counters cover observed
application message payloads associated with turns. They exclude TLS framing,
HTTP headers and WebSocket control traffic.

The `token_kind` values are `input`, `cached_input`, `output` and `reasoning`.
Cached input is part of input, and reasoning is part of output. Omitted usage
fields produce no token sample. MAG observes JSON and events up to 1 MiB and
forwards data independently of this observation limit. Histograms expose the
classic `_bucket`, `_sum` and `_count` series.

Native job reconciliation uses its durable ledger for
`mag_key_completed_jobs_total` and `mag_key_completed_consumption_total`
counters. They attribute terminal work to the submitting owner and key.
The corresponding `mag_owner_` counters aggregate across the owner's keys.
The `mag_key_completed_consumption_unknown` and
`mag_owner_completed_consumption_unknown` gauges count completed jobs still
missing a given measurement. When reconciliation fills a missing value,
the count falls or the series disappears. Request metrics count submission, polling,
cancellation and download traffic. Repeated polls and downloads do not add
completed consumption. `mag_key_job_accounting_gaps` and
`mag_owner_job_accounting_gaps` are gauges of outstanding ambiguous
submissions and unreconciled outcomes. `mag_service_jobs_scrape_success`
indicates whether a scrape read the ledger successfully. Consult the
per-unit gaps when interpreting totals. For example, a confirmed MinerU
completion without pages contributes a document and one missing pages
measurement.

Request and consumption metrics are available with session history disabled. The separate [CLI usage reports and limits](keys.md#limits-and-statistics) use durable accounting and do not depend on scraping or session history. Their activation-time historical snapshots have different coverage from current counters.

MAG stores request and synchronous consumption aggregates in the configured database. Keep it across restarts and upgrades and use a consistent backup. An interrupted process can lose work that did not reach a terminal response or session teardown. `mag_usage_persistence_errors_total` counts failed writes in the current process.

Cumulative database-backed series are shared across replicas. Scraping each replica exposes the same totals: select one healthy target or deduplicate these series before aggregation; summing replicas double counts them. Process-local series and subscription observations can differ between replicas.

## Subscription usage

MAG seeds observations during subscription startup validation and refreshes
them every five minutes. Each configured ChatGPT subscription has one worker
that uses its configured provider and proxy settings. Scrapes read cached
results. A failed poll retains the last valid snapshot. All metrics in the
table have a `subscription` label. Upstream usage fields are emitted when
available. Account IDs, emails and credentials are excluded.

| Metric | Type | Extra labels or meaning |
| --- | --- | --- |
| `chatgpt_subscription_info` | Gauge | `plan`. Value is 1 for the reported plan. |
| `chatgpt_requests_allowed`, `chatgpt_limit_reached` | Gauge | `limit`. Boolean values are 0 or 1. |
| `chatgpt_usage_ratio`, `chatgpt_limit_window_seconds`, `chatgpt_limit_reset_timestamp_seconds`, `chatgpt_limit_reset_after_seconds` | Gauge | `limit`, `window`. Usage is a ratio. Reset time is reported as Unix seconds or seconds remaining at collection. |
| `chatgpt_limit_reached_info` | Gauge | `reason`. Value is 1 for the reported reason. |
| `chatgpt_model_available`, `chatgpt_model_available_at_timestamp_seconds`, `chatgpt_model_credits_would_enable` | Gauge | `model`. Availability time is in Unix seconds. |
| `chatgpt_credits_available`, `chatgpt_credits_unlimited`, `chatgpt_credits_overage_limit_reached`, `chatgpt_credits_balance` | Gauge | Reported credit status and balance. |
| `chatgpt_credits_approx_messages` | Gauge | `kind` (`local` or `cloud`), `bound` (`min` or `max`). |
| `chatgpt_reset_credits_available_count`, `chatgpt_reset_credits_applicable_available_count` | Gauge | Available and applicable reset credits. |
| `chatgpt_spend_control_reached`, `chatgpt_spend_control_individual_limit` | Gauge | Reported spend controls. |
| `chatgpt_usage_scrape_success` | Gauge | 1 after successful collection, 0 otherwise. |
| `chatgpt_usage_scrape_duration_seconds` | Gauge | Duration of the last collection attempt. |
| `chatgpt_usage_last_success_timestamp_seconds` | Gauge | Last successful collection time in Unix seconds. |
| `chatgpt_usage_scrape_errors_total` | Counter | `reason`. Failed collection attempts in the current process. |

The `limit` label identifies `main`, `code_review` or a provider-named
additional limit. The `window` label is `primary` or `secondary`. Check
collection success and time since last success before using cached usage in an
alert. A successful Prometheus scrape can still contain stale subscription
data.

## Subscription routing and attribution

These metrics describe ChatGPT subscription routing. Local upstream traffic and
requests without an attributed subscription do not contribute to the request
or token counters. Attribution starts with this version; existing totals are
not backfilled. Requests count completed observations, including those without
provider usage, but exclude WebSocket connection attempts. Token counts use
provider-reported usage and the `token_kind` values described above.

| Metric | Type | Labels and meaning |
| --- | --- | --- |
| `mag_subscription_requests_total` | Counter | `group`, `subscription`. Attributed requests and WebSocket turns. |
| `mag_subscription_tokens_total` | Counter | `group`, `subscription`, `token_kind`. Attributed provider-reported tokens. |
| `mag_subscription_bindings` | Gauge | `subscription`. Current conversation assignments, excluding session aliases and key pins. A scan error omits the samples. |
| `mag_subscription_quota_policy_percent` | Gauge | `group`, `window`, `threshold`. Effective remaining-quota thresholds; `threshold` is `stop_new` or `reject`. |
| `mag_subscription_eligible` | Gauge | `group`, `subscription`, `scope` (`new` or `existing`). Eligibility under cached router observations; `NaN` means a healthy subscription has no quota observation yet. |
| `mag_subscription_quota_rejections_total` | Counter | `group`, `subscription`, `reason` (`policy` or `provider`). Policy counts blocked selection attempts, including alternatives; provider counts quota notifications, deduplicated per source until the next admitted socket turn. |
| `mag_subscription_reassignments_total` | Counter | `group`, `from_subscription`, `to_subscription`. Completed key pin switches. |

Request and token totals persist in the configured database. Rejection and
reassignment counters reset on process restart. Bindings are read from the
persisted affinity state at scrape time. Eligibility uses cached router state,
not a fresh provider poll; after restart it cannot establish prior quota
observations until routing observes them again. Check subscription collection
success and freshness before drawing conclusions about quota. A missing series
is not necessarily zero: counters appear after their first observation, and
binding samples can be omitted on a state read error.

## Session monitoring

These families require optional [session history](session-history.md).
Aggregate metrics use the scrape token. Session detail uses the private
admin API and its separate token.

| Metric | Type | Labels and meaning |
| --- | --- | --- |
| `mag_key_sessions_total` | Counter | `key_id`, `key_alias`. Lifetime sessions observed per key. |
| `mag_key_unattributed_requests_total` | Counter | `key_id`, `key_alias`, `model`. Forwarded generation without a usable chat ID, excluding warmups and compaction. |
| `mag_key_unattributed_tokens_total` | Counter | Same labels plus `token_kind`. Provider-reported tokens for those requests. |
| `mag_key_unattributed_usage_missing_total` | Counter | `key_id`, `key_alias`, `model`. Unattributed requests without reported usage. |
| `mag_session_persistence_errors_total` | Counter | Write or pruning failures in the current process. |
| `mag_session_scrape_success` | Gauge | 1 when the database snapshot can be read, 0 on failure. Inference and subscription metrics remain available. |

Unattributed requests and tokens are already part of the inference totals.
Session retention removes detail while preserving the lifetime counters.

## Query from Grafana

Select your Prometheus data source in Grafana Explore. First query
`up{job="mag"}`, then use the examples below. Choose a single `instance` or
account for Prometheus replica labels when the same MAG state is scraped
through multiple targets.
[Grafana Prometheus data source](https://grafana.com/docs/grafana/latest/datasources/prometheus/)

Forwarded requests per second by model and outcome:

```promql
sum by (model, outcome) (rate(mag_key_requests_total{job="mag"}[5m]))
```

Reported output tokens per second by key and model:

```promql
sum by (key_id, model) (rate(mag_key_tokens_total{job="mag", token_kind="output"}[5m]))
```

95th percentile time to first token by model, in seconds:

```promql
histogram_quantile(0.95, sum by (model, le) (rate(mag_key_time_to_first_token_seconds_bucket{job="mag"}[5m])))
```

Seconds since the last successful collection for each configured subscription:

```promql
time() - chatgpt_usage_last_success_timestamp_seconds{job="mag"}
```

Attributed request rate by subscription:

```promql
sum by (group, subscription) (rate(mag_subscription_requests_total{job="mag"}[5m]))
```

Subscriptions currently ineligible for new conversations:

```promql
mag_subscription_eligible{job="mag", scope="new"} == 0
```

Quota rejection attempts by reason:

```promql
sum by (group, subscription, reason) (rate(mag_subscription_quota_rejections_total{job="mag"}[5m]))
```
