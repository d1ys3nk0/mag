# Contributing to MAG

Use Go 1.27.5 and Task v3. Run commands from the module root.

```sh
task check
task go:install
task snapshot
```

The check task verifies formatting, module consistency, vet, race-enabled tests, Staticcheck, known vulnerabilities and committed secrets. Snapshot builds require GoReleaser v2 and produce Linux archives for amd64 and arm64 in `dist/`. The release workflow checks a semantic version tag before publishing.

## Verification

Run the optional grouped client checks with an installed Codex CLI.

```sh
MAG_TEST_CODEX=1 go test -race -count=1 -run '^TestCodexGroupedRouterResume$' -v ./internal/proxy
MAG_TEST_CODEX=1 MAG_TEST_CODEX_WEBSOCKET=1 go test -race -count=1 -run '^TestCodexGroupedWebSocket$' -v ./internal/proxy
```

The checks give isolated Codex processes a scoped MAG key through `env_key` and configure an explicit group URL. The HTTP check exercises a scripted tool call, reasoning, continuation, compaction and resume. The WebSocket check requires an upstream upgrade. Both use a synthetic upstream. Provider tests cover model discovery and the dedicated compact route directly against a local server. Keep real credentials, request bodies and transcripts out of fixtures and logs.

Run the OpenCode v2 check with an installed CLI. It discovers the model through the OpenAI catalog, then uses a scripted read tool and checks that MAG forwards its result through ChatGPT Responses translation. The client runs with a temporary home and a synthetic upstream.

```sh
MAG_TEST_OPENCODE=1 go test -race -count=1 -run '^TestOpenCodeGroupedToolTurn$' -v ./internal/proxy
```

Before claiming live compatibility, use a dedicated authorized test profile and a disposable workspace. Record the Codex version and model. Compare a new conversation, model discovery, reasoning, a read-only tool call, continuation, cancellation, resume and compaction with direct Codex. Record transport, route, outcome and any differences. If a request is incompatible, preserve the error and investigate client configuration. Never normalize the payload to make a check pass.

### Self-hosted compatibility

Run a disposable upstream with a local or public test model and record its runtime revision, model identifier and llama.cpp or Basalt settings. Exercise native HTTP Responses, including text streaming, function calls and results, usage, cancellation and full-history continuation. Use an isolated Codex configuration with HTTP transport and a group-scoped key. Test discovery, switching and resuming through MAG separately from the direct upstream smoke test.

Record which compaction behavior the client used. An HTTP 404 from an upstream's dedicated compact endpoint does not establish whether the same Codex build can complete compaction with ordinary Responses. Treat verified hardware and model combinations separately from fixture coverage. Qualify reasoning and vision before declaring them in a deployable catalog.

## Design

Keep the command entrypoint thin. The CLI owns command parsing, output and server lifetime. Subscriptions coordinate ownership across processes. The credential package persists opaque session data. The ChatGPT provider owns sign-in, authorization and refresh. Self-hosted routes are selected by model ID from the group configuration. Test supported operations and authorization for each backend.

Keep inference bodies out of the provider interface. The router checks the client key and URL group before the proxy handles transport. Cover any new header exception with a focused test and explain why it is necessary. Use synthetic data and exercise observable behavior at the smallest useful public boundary.

## Container checks and releases

Run `task docker:build` to build `mag:local`, `task docker:test` to test that image against the current commit, or `task docker:check` for both. Use Docker with Buildx, recent Compose v2 or newer and OpenSSL. The test runs a Python HTTPS fixture in an isolated Docker network, uses the invoking UID for a temporary bind mount and exercises multiple synthetic subscriptions, missing and invalid credentials, authentication, routing, model policy, refresh, lock contention, shutdown and recreation. It requires no subscription. The standard `task check` does not require Docker.

Branch pushes and pull requests build both Linux architectures and test the native Ubuntu runner image. Only a canonical `vX.Y.Z` release tag publishes archives and a multi-platform GHCR image tagged `X.Y.Z`, `X.Y` and `latest`. Release tags advance both moving aliases, so publish stable versions in order. The release job needs package write permission. Keep the package linked to the source repository and check its visibility against the repository before announcing a release. The final job checks archive hashes, manifests, build metadata and the pulled image.

### PostgreSQL rollout verification

Run `sh scripts/rollout.sh` with `MAG_TEST_DATABASE_URL` pointing to an isolated disposable PostgreSQL database. The script builds the candidate and tests mixed-version operation and rollback against the latest earlier reachable release tag with PostgreSQL support. Set `MAG_TEST_PREVIOUS_BINARY` to select an explicit previous binary. Fetch full history and tags when selecting automatically. For the first PostgreSQL release, no earlier compatible tag exists, so the script tests the candidate against itself; this does not establish compatibility with a prior release. The PostgreSQL rollout CI workflow runs the same script with a disposable PostgreSQL 17 service on pushes, pull requests and manual dispatch. Never point this check at production data.
