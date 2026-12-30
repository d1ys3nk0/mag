# MAG client keys and LiteLLM migration

Each MAG key has its own ID and grants. An owner ID ties together the keys for
one principal and preserves that principal's group-scoped conversation
bindings. Use owner IDs from `mag keys list`. Display names may repeat.

```sh
mag --config ./config.yaml keys create --name "Operator" --group default
mag --config ./config.yaml keys create --owner OWNER_ID --name "Second device" \
  --group default --model MODEL_ID --allow-service SERVICE_ID
mag keys revoke FIRST_KEY_ID
```

Repeat `--group` for additional configured groups. Repeat `--model` and
`--allow-service` to allow multiple exact model and service IDs. Omitting
either allowlist leaves that dimension unrestricted within the granted groups
and their configured policies. An empty allowlist in registry data denies
every value in that dimension. Use ordinary stable owners for production apps in a dedicated group such as
`apps`. The `--service` flag identifies a legacy MAG
service principal. Use `mag keys rotate KEY_ID` to replace its credential with
the same grants. Rotation also works for personal credentials and preserves
the source credential's expiration. Revoke each credential by its own key ID.

## Import an offline snapshot

Prepare an owner-only JSON file from the LiteLLM instance and inspect the
ownership records before populating `verified_user_id`. Use a stable instance
identifier. Reuse that identifier for subsequent snapshots from the same
source. Copy the stored SHA-256 digest of each virtual key in hexadecimal.
Include source expiration and blocked or revoked flags where applicable. Keep
the file and registry in protected storage.

```json
{
  "instance": "litellm-eu",
  "owner_mappings": {
    "verified-user-id": "EXISTING_MAG_OWNER_ID"
  },
  "keys": [
    {
      "sha256": "<64 hexadecimal characters>",
      "verified_user_id": "verified-user-id",
      "expires_at": "2030-01-02T03:04:05Z",
      "blocked": false,
      "revoked": false
    }
  ]
}
```

Omit `verified_user_id` for keys without verified ownership. Each such key
receives its own owner. Verified users share an owner across snapshots of the
same instance. An optional `owner_mappings` entry links a verified user to an
existing personal MAG owner and grants access to that owner's bindings in
the granted groups. The mapping must be in place at first import for that
identity. An import that would change established ownership fails as a whole.

Use the server configuration and the same database and encryption settings as the server. For standalone SQLite, use the same OS user and `MAG_HOME`.

```sh
mag --config ./config.yaml keys import-litellm --file ./litellm-keys.json \
  --group default --model MODEL_ID --allow-service SERVICE_ID
```

The importer applies the MAG grants supplied on the command line. LiteLLM
budgets, policy, usage and affinity data are outside the snapshot format.
Existing clients keep using their original virtual key as the bearer
credential. Configure the ingress to map legacy external paths such as
`/v1/embeddings` to the appropriate MAG group path such as
`/apps/v1/embeddings`. When the ingress supplies this mapping, clients keep
their existing URLs. Direct callers use explicit group paths. The command
reports the count of inserted credentials. The active credentials and their
owner IDs appear in `mag keys list`.

Re-importing the same digest keeps its original MAG grants. A repeat import
can record a block or revocation or shorten an expiration. Revocation and
blocking are retained in the registry, so a stale snapshot cannot restore a
disabled key. Include any observed source revocations explicitly because
missing rows leave previously imported credentials in place. Keep the current
registry when restoring MAG to preserve its revocation state. Restoring old database state can restore revoked grants.
