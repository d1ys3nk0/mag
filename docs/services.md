# Native services

A group's `services` map adds HTTP routes at `/<group>/<service>/<path>`. The service name is a lowercase URL slug. MAG checks the active key's group and service grants on each request. Job access also requires the stable owner ID from submission. A replacement key for the same owner can use existing jobs when its current grant includes the service.

```yaml
---

groups:
  apps:
    services:
      mineru:
        base_url: http://mineru.internal
        api_key_file: /run/secrets/mineru-api-key
        adapter: mineru
        routes:
          - method: POST
            path: /v1/tasks
          - method: PUT
            path: /v1/tasks/{id}/uploads/{file}
          - method: GET
            path: /v1/tasks/{id}
          - method: POST
            path: /v1/tasks/{id}/cancel
          - method: GET
            path: /v1/files/{file}
          - method: GET
            path: /v1/files/{file}/content
      transform:
        base_url: https://transform.internal
        api_key_env: TRANSFORM_API_KEY
        routes:
          - method: POST
            path: /v1/transform
            operation: transform
            query: [language]
```

Set one of `api_key_file`, `api_key_env`, or `unauthenticated: true`. MAG sends an upstream bearer token when configured. Forwarding uses a fixed scheme, host, port and base path. Query parameters are accepted only when the route lists their names. Client credentials, cookies and forwarding headers are stripped. Upstream redirects are refused. Native service responses disable shared caching.

Generic routes support synchronous endpoints with exact paths. Only expose routes intended for the callers in the group. Async adapters restrict their routes to the methods and patterns below. The adapter defines the default operation name. A route can override it with `operation`.

| Adapter | Native API |
| --- | --- |
| `mineru` | `POST /v1/tasks`, `GET /v1/tasks/{id}`, `PUT /v1/tasks/{id}/uploads/{file}`, `POST /v1/tasks/{id}/cancel`, `GET /v1/files/{file}`, `GET /v1/files/{file}/content` |
| `gliner` | `POST /v1/entities`, `POST /v1/relations`, `POST /v1/classify`, `POST /v1/structures` |
| `pyannote` | `POST /v1/jobs`, `GET /v1/jobs/{id}`, `DELETE /v1/jobs/{id}`. To forward the speaker hint, add `query: [num_speakers]` to the submit route. |
| `video` | `POST /v1/videos`, `GET /v1/videos/{id}`, `GET /v1/videos/{id}/content` |

MinerU and video accept `HEAD` on their content routes when configured. Range headers, partial content and retry advice pass through. MinerU upload and result URLs point back through MAG. Keep the upstreams private so clients use the gateway for status, cancellation and content.

The request body limits default to 64 MiB, 512 MiB for pyannote and 256 KiB for GLiNER. Set `max_body_bytes` or `timeout_seconds` to override the service limit or the ten-minute request deadline. MAG streams request bodies, downloads and server-sent events. It reads bounded job metadata to validate ownership and account for work.

## Jobs and usage

Keep `native-jobs.sqlite` in the MAG state directory on persistent storage. The database holds job identifiers, owner and key IDs, and terminal measurements. MAG records ownership before returning an accepted submission and reconciles outstanding jobs after restart. Concurrent polls and reconciliation update the same job. Completion measurements are attributed to the submission key and count once. Request accounting tracks the key used for each client operation.

A successful MinerU task records documents and available page counts. GLiNER records successful text extraction requests. Pyannote records reported audio duration, and video records completed jobs and reported generated duration. Missing measurements appear in metrics. A later successful status response can supply a missing measurement for the existing completion. A backend that only returns video status and ID leaves generated duration unknown.

An interrupted submission can have an unknown outcome when the upstream accepted it but MAG did not receive or persist the acknowledgement. The ledger reports that gap. MAG never automatically resubmits the request. Outstanding jobs whose upstream no longer supplies status also appear as accounting gaps. Use stable service names and upstream origins for existing jobs, and allow time for reconciliation before moving a service or expiring its upstream results.
