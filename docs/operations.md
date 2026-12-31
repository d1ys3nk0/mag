# MAG database and rollout operations

## Storage and deployment

Standalone MAG uses SQLite at `MAG_HOME/mag.db` by default. Keep the directory private and persistent. Stop all MAG processes before copying the database for backup or restore. PostgreSQL enables stateless active-active replicas: set `MAG_DATABASE_URL` to the same PostgreSQL URL for every server and administrative CLI process. Use a private database, protected transport and database credentials, and a consistent PostgreSQL backup. Each replica needs the same MAG configuration and access to its referenced upstream and monitoring secrets.

Optionally set `MAG_ENCRYPTION_KEY` to standard base64 encoding of exactly 32 random bytes before initializing the database. MAG encrypts OAuth state with AES-GCM; without the key OAuth state is stored unencrypted. This setting protects OAuth state, not the entire database. Store the key separately from the database backup. Every process must use the same mode and key; missing, different, malformed or newly added keys cause startup to fail against an initialized database. Preserve the key for restore. There is no automatic conversion or key rotation between modes.

MAG does not import the earlier file-based state. Provision a new database, reissue client keys, reauthenticate subscriptions and update clients. Prior affinity, job ledger and monitoring history do not migrate. Keep the old state and its compatible release for recovery; restoring stale database backups can restore revoked grants or expired OAuth sessions.

The standalone [Compose example](../compose.yml) persists `/data`. The [PostgreSQL example](../compose.postgres.yml) starts two MAG services against an independently provisioned database; it does not provision PostgreSQL or a load balancer. Supply `MAG_DATABASE_URL`, the optional shared encryption key and referenced secrets to Compose, provide `config.yaml`, then run `docker compose -f compose.postgres.yml up -d`. Put a readiness-aware load balancer in front of both published ports. Use the same environment for one-off `mag auth` and `mag keys` commands. Do not mount a shared SQLite file for active-active replicas.

`GET /readyz` and `HEAD /readyz` require no client key. They return 200 when the database is reachable and the server is accepting work, 503 during drain or database failure, and 405 for other methods. A successful readiness probe is not a guarantee of upstream availability. Restrict access to the listener and terminate TLS for remote traffic.

## OAuth recovery

Before exchanging a refresh token, MAG commits an attempt fence in the shared database. If the exchange outcome is unknown, MAG does not replay the old refresh token: after the attempt deadline (about 55 seconds), reauthenticate the subscription with `mag auth`. Login or logout replaces the pending attempt immediately, and an older exchange cannot overwrite that change. HTTP 429 publishes a shared retry deadline using `Retry-After` with a minimum five-second delay. A database failure while saving an exchange can also leave the outcome unknown; restore database connectivity and reauthenticate when required.

## Upgrading from v0.8.0

The first v0.9.0 process or administrative CLI that opens the database migrates the key registry from the v0.8.0 array to an incompatible envelope. v0.8.0 rejects the migrated registry. Do not mix v0.8.0 and v0.9.0 processes against the same database.

1. Remove all v0.8.0 replicas from traffic and drain in-flight HTTP, SSE and WebSocket connections. Stop every replica and administrative CLI process using the database.
2. Take a consistent backup and retain the v0.8.0 binary, configuration and encryption key. Start v0.9.0 with the same database and key, then verify readiness, migrated users, key permissions and client access before restoring traffic.
3. If migration or verification fails, stop all v0.9.0 processes. Recovery to v0.8.0 requires restoring the pre-migration backup; it discards all database changes since that backup and can restore revoked grants or stale OAuth credentials. Reconcile those effects and reauthenticate if necessary before resuming traffic.

Migration preserves database credentials, affinity and identity attribution. Existing owners become users; ownerless keys receive separate users. Migrated user permissions are independent unions of active key permissions in each dimension, while each existing key retains its own restrictions. New keys can combine resources made available by those unions, so review user permissions before issuing them. Revoked, expired and blocked keys do not contribute to the union. Historical lifetime snapshots are reported separately from post-activation usage.

## Rolling upgrades and rollback

MAG v0.11.0 introduces Base62 client keys without changing the registry schema. Existing MAG and LiteLLM-imported keys continue to work. MAG v0.10.0 and earlier cannot authenticate keys created or rotated in the new format. During a mixed-version rollout, keep clients on their existing credentials. Keep those credentials active while binary rollback to v0.10.0 is an option. If you roll back, use the existing credentials until the newer version is restored.

On gateway startup, confirmed jobs still running from before usage accounting count toward concurrent job limits. Their submission times appear as unknown. They retain their original job ownership and release capacity on a confirmed terminal outcome or by manual operator release. Any measurements they report at completion appear in historical lifetime statistics. At initial activation, earlier submissions with a known timestamp and no upstream acknowledgement count until the configured uncertainty timeout expires or an operator releases them. Uncertain submissions with an unknown timestamp remain in the legacy reconciliation ledger, as do previously unbound uncertain submissions if native usage accounting was already enabled before this upgrade.

Use compatible adjacent releases (N and N-1) and expand/contract database changes: first deploy additive schema changes that both versions can use, then migrate behavior, and remove old schema only in a later release after the old version and rollback window are retired. Verify compatibility before rollout; an older binary is not automatically compatible with a new schema. Back up the database and retain the prior image, configuration and encryption key. Do not restore an old backup casually: it can discard newer writes and reinstate revoked access.

Add a new replica and wait for readiness before routing traffic to it. Remove an old replica from the load balancer before stopping it, and let in-flight HTTP requests, SSE and WebSockets drain. `server.shutdown_timeout` is a positive YAML duration, defaults to `15m`, and bounds the drain including WebSockets and SSE. Set the orchestrator's termination grace period longer than this timeout; the Compose examples use 16 minutes. Connections still active at the deadline are closed, so clients must reconnect. Replace replicas one at a time and verify readiness and traffic throughout. On failure, stop the rollout, route traffic to healthy compatible replicas and restore the prior image without rolling back schema; investigate before retrying. Restore a database backup only as an explicit recovery operation with its data-loss and credential implications understood.

The isolated PostgreSQL rollout check exercises the coordinated legacy transition and a rolling check with a compatible pair. See [contributor verification](../CONTRIBUTING.md#postgresql-rollout-verification).
