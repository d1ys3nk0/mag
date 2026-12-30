# MAG session history

Add a `monitoring` block with `admin_token_env` or `admin_token_file` and
configure `metrics.listen` to enable session history. The admin token must
contain at least 24 characters without whitespace, must be distinct from the
scrape token, and cannot use the `mag_` prefix. Supply each secret from a
protected environment or file and restart MAG after rotation. The admin API
shares the metrics listener. Keep it on a private network or protected tunnel
and use TLS across untrusted networks.

MAG stores session metadata and usage in the configured database. Restrict access to the database and backups. For standalone SQLite, stop MAG before backing up `MAG_HOME/mag.db`; use a consistent PostgreSQL backup for shared deployments. Retention uses each session's last activity.
`monitoring.retention_days` defaults to `0`, which retains history
indefinitely.

[Request and consumption metrics](prometheus.md#gateway-requests) work
independently of session history and aggregate usage by stable owner across
key rotations. Session history uses each request's key for per-chat diagnostics.

## Admin HTTP API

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

The session summary reports partial, continuation and unknown-start sessions
separately from diagnosed sessions. Context components are estimates. Service
context comprises base, developer and tool context, and MCP is a subset of tool
context. First input and usage come from the provider when available.
Cached-input share requires input and cached-input counters for every request.
A warmup alone does not establish a session start.

See [Prometheus metrics](prometheus.md#session-monitoring) for aggregate monitoring.
