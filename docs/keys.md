# Users, keys and usage limits

Use a compatible CLI with the server's database, configuration and encryption settings. For SQLite use the same OS user and `MAG_HOME`. Users have immutable IDs and unique names; keys belong to a user and have separate IDs. Renaming a user preserves identity and conversation bindings. Deletion revokes the user's keys, retains history and reserves the username.

```sh
mag users create --name alice --groups-only default
mag keys create --name "Personal" --user alice
mag keys create --name "Automation" --user alice --models-deny gpt-5.4-pro
mag users info alice --period monthly
mag keys list --user alice
mag keys info KEY_ID --period lifetime --json
mag users update alice --name alice-dev
mag keys rotate KEY_ID
mag keys rotate KEY_ID --prefix TeAm
mag keys revoke KEY_ID
```

Key creation and rotation print a secret once. Capture it directly in protected storage. Rotation retains the permissions and expiration and shares the original credential's budget. Check access with the replacement, then revoke the old key. If output fails after saving a key, list and revoke it before retrying.

New keys have a 43-character Base62 secret. Use `--prefix TeAm` with `keys create` or `keys rotate` to prepend `TeAm` directly to those 43 characters. Prefixes accept only ASCII letters and digits and preserve case. Omitting the flag or passing `--prefix ""` produces the unprefixed format. Rotation uses the prefix supplied to that command.

Copy the entire JSON `secret` value into the client. It contains only letters and digits. MAG stores its hash and displays the secret only when issuing it. The separate JSON `id` identifies the grant for `keys info`, `keys rotate` and `keys revoke`. Existing MAG keys keep working.

Both users and keys accept `--groups-only`, `--groups-deny`, `--models-only`, `--models-deny`, `--services-only` and `--services-deny`. Values are comma-separated exact identifiers. Choose at most one filter per dimension. Omitted filters add no restriction. The effective permissions are the intersection of gateway, user and key policies, evaluated dynamically. For updates, omitted flags preserve the existing filter; an explicit empty value clears that dimension, for example `mag users update alice --groups-only ''`. Gateway model rules can also contain patterns as described in the README.

Existing LiteLLM-imported credentials continue to authenticate after migration, subject to their existing restrictions. New LiteLLM imports are no longer supported. Existing ingress mappings may continue to map legacy external paths to the relevant MAG group.

## Limits and statistics

```sh
mag limits set --user alice --unit total_uncached --period monthly --limit 100000000
mag limits set --key KEY_ID --model gpt-5.4 --unit output --period daily --limit 50000
mag limits set --user alice --service mineru --unit pages --period monthly --limit 10000
mag limits set --user alice --service mineru --unit concurrent_jobs --limit 3
mag limits list --user alice --json
mag limits remove LIMIT_ID
```

`set` creates or replaces the policy for the same subject, scope, unit and period. Limits pool usage across groups; model and service scopes match exact identifiers. Supported periods are `hourly`, `daily`, `weekly`, `monthly` and `lifetime`; weeks begin Monday. The `usage.timezone` IANA zone defaults to UTC. The CLI uses the configured zone, so point it at the same configuration as the server. `concurrent_jobs` is a current slot limit and has no calendar period.

Generation and compaction support `total`, `total_uncached`, `input`, `input_uncached` and `output`; embeddings also support `texts` and applicable input and total units. Transcription and pyannote use `audio_seconds`; MinerU uses `documents` and `pages`; GLiNER uses `texts`; video uses `jobs` and `generated_seconds`. Native services also record `requests`, `input_bytes`, `output_bytes` and `total_bytes`.

Usage accumulates from activation even without limits. Each applicable user and key limit is checked independently. Consumption budgets are soft: accepted work finishes and concurrent requests or stale replica caches can overspend. `usage.cache_ttl` defaults to five seconds. At exhaustion HTTP requests receive 429 with limit details and, when applicable, `Retry-After`; WebSocket turns receive structured errors. A failed required enforcement check returns 503. Limit details include aggregate user consumption visible to the affected key holder.

Concurrent job slots are reserved atomically across replicas. Confirmed running jobs retain slots until terminal; uncertain submissions are released after `usage.uncertain_job_timeout` (default `1h`). Timeout release can temporarily allow upstream concurrency to exceed the cap. `mag users info` or `mag keys info` shows active reservations; use `mag limits release JOB_ID` only after verifying the job state. This ID is the internal reservation ID displayed by the info command, not the upstream job ID.

`users info` and `keys info` default to the current month and accept `--period` and `--json`. They report outcomes, measured consumption, gaps, limits and jobs; key reports distinguish individual usage from the shared rotation budget. Missing measurements are distinct from reported zero. Lifetime reports show the pre-activation gateway metrics snapshot and terminal measurements from jobs submitted before activation separately from new counters because their coverage differs. Historical job totals include measurements reported after activation. Statistics do not require Prometheus or session history. Protect backups: restoring old database state can restore revoked grants or stale credentials.
