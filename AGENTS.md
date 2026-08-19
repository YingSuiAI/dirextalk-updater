# Dirextalk Updater

`dirextalk-updater` is the root host mutation and recovery boundary for a containerized message server. Keep it independent so upgrade progress, restart, desired state, and watchdog recovery remain available while the app is down; component APIs, not the updater status route, own version presentation.

## Supported Contract

- Version 1 supports Ubuntu 22.04 and 24.04 on `linux/amd64`. Host-mutating commands fail closed elsewhere; read-only version/release inspection may run on development hosts.
- The frozen v1 control API stays on the root-owned Unix socket. Do not add TCP, arbitrary service names, Compose paths, commands, images, digests, or shell input.
- Read the README's frozen v1 API/runtime contract and focused tests before changing routes, request shapes, allowlists, job semantics, or watchdog behavior.
- The completed root-owned split receipt owns the fixed Message Server and three-container Agent topology. API callers request declarative operations only.

## Safety Invariants

- Require root and root-owned regular non-symlink config/token files with exact `0600` permissions.
- Treat control and per-job bearers as secrets. Persist hashes/references only; keep tokens out of logs, errors, argv, fixtures, and reports.
- Persist state atomically and durably. Create a job and enter `upgrading` transactionally; allow one active job and reject external desired-state changes while it runs.
- Same-key idempotent replay recovers the committed job and remains bound to its component, target version, and Agent minimum server version.
- Server and Agent release wrappers own the receipt-bound original image and restore it after a failed apply. The updater retries a fully restored update at most three times; after the final failure it keeps a verified original release running, and enters maintenance only when the original release cannot be verified.
- The updater does not back up, retain, or delete application images. Protected wrappers own exact rollback to their receipt-bound version tag and precise cleanup of an unreferenced old image; never add global prune or forced shared-image deletion here.
- The authenticated upstream server owns central target-version authorization. The updater accepts one five-field `server|agent` job shape, revalidates the receipt-bound runtime, and never rediscovers release metadata. It does not accept plan tokens, client versions, compatibility requests, or old state schemas.
- Agent job admission verifies the exact protected receipt, environment, container, and image release identity without requiring the current Agent runners to be healthy. The exact receipt-bound Message Server must still be healthy and satisfy the stable minimum; post-update and watchdog inspection still require the complete runtime to be healthy.
- The watchdog operates only fixed code-owned services and the current receipt-bound canonical image identity. A single five-minute ticker owns reconciliation; Docker events do not bypass the interval. It does not discover releases, pull `latest`, migrate, or expand its repair scope.

## Change And Verification

1. Reproduce the contract/state transition and add a focused failing test when behavior changes.
2. Make the smallest change in the owning package; preserve the frozen API unless an explicit versioned contract change is approved.
3. Run `go test ./...`, `go test -race ./...`, `go vet ./...`, `go mod verify`, and `git diff --check` for behavior changes.
4. Build `CGO_ENABLED=0 GOOS=linux GOARCH=amd64` and use the applicable Ubuntu CI/host integration for platform-mutating changes.
5. Review and commit only current-task changes.

Stable publication uses canonical `vX.Y.Z` tags and the repository release workflow. Pushing tags, creating Releases, uploading assets, or changing external state requires explicit authorization; local preparation and verification do not grant it.
