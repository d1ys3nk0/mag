# Contributing to MAG

Use Go 1.27.5 and Task v3. Run commands from the module root.

```sh
task check
task go:install
task snapshot
```

The check task verifies formatting, module consistency, vet, race-enabled tests, Staticcheck, known vulnerabilities and committed secrets. Snapshot builds require GoReleaser v2 and produce macOS and Linux archives for amd64 and arm64 in `dist/`. The release workflow checks a semantic version tag before publishing.

## Verification

Run the optional local client check with an installed Codex CLI.

```sh
MAG_TEST_CODEX=1 go test -race -count=1 -run TestCodexClient -v ./internal/proxy
MAG_TEST_CODEX=1 MAG_TEST_CODEX_WEBSOCKET=1 go test -race -count=1 -run TestCodexClient -v ./internal/proxy
```

This runs the real client with temporary configuration in both authorization modes. A synthetic upstream supplies the response. The test exercises client configuration and forwarding without using a ChatGPT account. Proxy tests also exercise WebSocket upgrades, streaming, cancellation and header handling. Provider tests use synthetic sessions and local HTTP servers. Keep real credentials, request bodies and transcripts out of fixtures and logs.

The first command exercises HTTP fallback. The second requires a successful WebSocket upgrade without fallback. Before the rename, an isolated Codex 0.179.0 session passed a scripted tool call, reasoning item, continuation and resume through STP. With a low automatic compaction threshold, Codex sent the summarization request to `/responses` and reused the summary on the next turn. It did not request the model catalog or the dedicated compact route in that session. The provider tests exercise both routes directly against a local server.

Before claiming live compatibility, use a dedicated authorized test profile and a disposable workspace. Record the Codex version and model. Compare a new conversation, model discovery, reasoning, a read-only tool call, continuation, cancellation, resume and compaction with direct Codex. Record transport, route, outcome and any differences. If a request is incompatible, preserve the error and investigate client configuration. Never normalize the payload to make a check pass.

## Design

Keep the command entrypoint thin. The CLI owns command parsing, output and server lifetime. Subscriptions coordinate ownership across processes. The credential package persists opaque session data. A provider owns sign-in, authorization, refresh, status and fixed upstream routing. Register new implementations at the subscription boundary and test their supported routes and identity rules.

Keep inference bodies out of the provider interface. The router checks the client key and URL group before the proxy handles transport. Cover any new header exception with a focused test and explain why it is necessary. Use synthetic data and exercise observable behavior at the smallest useful public boundary.

## Container checks and releases

Run `task docker:build` to build `mag:local`, `task docker:test` to test that image against the current commit, or `task docker:check` for both. Use Docker with Buildx, recent Compose v2 or newer and OpenSSL. The test runs a Python HTTPS fixture in an isolated Docker network, uses the invoking UID for a temporary bind mount and exercises multiple synthetic subscriptions, missing and invalid credentials, authentication, routing, model policy, refresh, lock contention, shutdown and recreation. It requires no subscription. The standard `task check` does not require Docker.

Branch pushes and pull requests build both Linux architectures and test the native Ubuntu runner image. Only a canonical `vX.Y.Z` release tag publishes archives and a multi-platform GHCR image tagged `X.Y.Z`, `X.Y` and `latest`. Release tags advance both moving aliases, so publish stable versions in order. The release job needs package write permission. Keep the package linked to the source repository and check its visibility against the repository before announcing a release. The final job checks archive hashes, manifests, build metadata and the pulled image.
