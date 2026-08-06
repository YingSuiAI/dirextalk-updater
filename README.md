# Dirextalk Updater

Dirextalk Updater is the root-owned host recovery and Agent release boundary for
the Dirextalk split deployment. It stays available while application
containers restart, listens only on a Unix socket, and accepts no caller-owned
shell, Compose path, output directory, service, image, digest, repository, or
URL.

The current daemon has one production runtime: the receipt-bound split stack at
`/var/dirextalk-message-server/split`. It observes and repairs only the exact
message-server, Agent, extension-runner, and core-runner container identities
recorded by that installation. The three Agent services must run one immutable
`dirextalk/agent@sha256:...` image.

Version 1 supports Ubuntu 22.04 and 24.04 on `linux/amd64`.

## Development

Normal development requires Go 1.24 or newer. Formal release assets are built
with exactly Go 1.24.13.

```text
go test ./...
go test -race ./...
go vet ./...
go mod verify
```

Local builds identify themselves as `v0.0.0-dev+local`:

```text
go build -o dirextalk-updater ./cmd/dirextalk-updater
./dirextalk-updater version
```

`serve` fails closed outside Ubuntu 22.04 or 24.04 `linux/amd64`. `version` is
read-only and may run on development systems.

## Runtime configuration

The default config is `/etc/dirextalk-updater/config.json`:

```json
{
  "schema_version": 1,
  "state_dir": "/var/lib/dirextalk-updater",
  "socket_path": "/run/dirextalk-updater/http.sock",
  "control_token_file": "/etc/dirextalk-updater/control-token"
}
```

No runtime-layout or Compose selector exists. Unknown configuration fields are
rejected. Start the daemon as root with
`dirextalk-updater -config <path> serve`. The config and control-token files
must be root-owned regular non-symlink files with permissions exactly `0600`.
Runtime state is stored by restrictive atomic replacement.

The split output directory must be root-owned mode `0700`; `.env`, `.manifest`,
and `.cleanup-receipt` must be root-owned regular files with mode `0400`. Their
identities and hashes must match the completed production receipt. Every parent
of the output and wrapper paths must be a root-owned, non-symlink directory
that is not group/world writable.

The installation must provide these fixed root-owned, non-group/world-writable
executables:

- `/var/dirextalk-message-server/deploy/split-agent/scripts/update-agent-local.sh`
- `/var/dirextalk-message-server/deploy/split-agent/scripts/update-message-server-local.sh`
- `/var/dirextalk-message-server/deploy/split-agent/scripts/restart-agent-local.sh`

The wrappers require Bash, coreutils, awk, grep, Python 3, jq, Docker Engine,
and Docker Compose v2.

## Frozen Unix control API

The API prefix is `/_dirextalk/updater/v1/`; every control route requires the
root-owned control token. The Message Server obtains the authoritative Agent
target from the central fixed `appId=1&channelId=agents` record, validates its
canonical `version` and `preVersion`, then sends them as `agent_version` and
`agent_minimum_server_version` in the existing status request. The updater does
not discover a local channel or contact GitHub.

All six status fields are required and strictly typed:

```json
{
  "current_version": "v1.1.1",
  "current_schema_version": 2,
  "current_schema_compat_version": 1,
  "client_version": "v1.0.2",
  "agent_version": "v1.0.1",
  "agent_minimum_server_version": "v1.1.1"
}
```

The updater reads current Agent and Message Server versions only from the
receipt-bound running containers and their OCI version labels. A compatible
newer Agent produces one `agent_upgrade` operation with an opaque 15-minute
plan token. The plan binds current Agent version, target Agent version, and
minimum Message Server version. Client version is not an Agent compatibility
gate.

Agent apply accepts only:

```json
{
  "plan_token": "opaque-token",
  "idempotency_key": "lowercase UUID",
  "confirm": "apply_release_change"
}
```

The plan token and per-job bearer are persisted only as hashes. Job creation is
atomic with the `upgrading` desired state, permits one active job, and
re-inspects the runtime after cancelling and waiting for any watchdog repair.
Same-key replay rotates the bearer without cancelling a repair.

The updater invokes the update wrapper with exactly:

```text
/var/dirextalk-message-server/split <target-version> <minimum-server-version>
```

The wrapper independently verifies that the receipt-bound running Message
Server OCI version satisfies the minimum, then owns the one-image migration,
three-container recreation, health checks, receipt/environment commit, and
exact rollback transaction. Exit `0` means success, `3` means an expected
negative result, and `1` means an infrastructure or rollback failure. After a
nonzero result the updater re-inspects the protected receipt and containers:
healthy old version records `rolled_back`, healthy target records an
interrupted success, and an unverifiable state enters maintenance.

The watchdog uses the same receipt-bound identities. It never discovers a
release, pulls `latest`, or expands its repair scope. It only repairs while the
desired state is `running`, after three failed observations, with at most three
attempts in ten minutes and a fifteen-minute degraded cooldown.

An empty `{}` status request reads the Message Server version from the same
receipt-bound container and immutable environment identity. A direct
target-version job invokes the fixed wrapper with exactly:

```text
/var/dirextalk-message-server/split <target-version>
```

The wrapper derives only `docker.io/dirextalk/message-server:<target-version>`,
resolves it to an immutable repository digest, recreates only the
`message-server` service through the canonical split Compose files, and
transactionally commits the protected image attestation, manifest,
environment, and cleanup receipt. Before any mutation it writes a durable
journal. Re-invoking the same target after a process or host interruption uses
that journal to finish committing the target or exactly restore the previous
immutable image and protected control files. Exit `0` means success, `3` means
an expected negative result, and `1` means an infrastructure or rollback
failure. The updater always re-inspects the receipt-bound runtime before
recording success, an available prior runtime, or maintenance. The old Compose
runtime is not wired by the production command and cannot be selected through
config or API.

## Release assets

A stable `vX.Y.Z` tag runs CI on `ubuntu-24.04` with Go 1.24.13, builds one
statically linked `linux/amd64` binary twice with separate caches, requires
byte-identical output, verifies its embedded identity, and publishes exactly:

- `dirextalk-updater-linux-amd64`
- `dirextalk-updater-linux-amd64.sha256`
- `dirextalk-updater-release.json`

The manifest binds version, source commit, build time, supported OS,
architecture, Ubuntu version, asset name, and SHA-256 digest. Installers resolve
a formal tagged release and verify the manifest and checksum; a movable
`latest` URL is never an immutable installation target.

The build time is the tagged commit's UTC commit timestamp. From a clean
checkout of that commit, use the same contract as CI:

```text
VERSION=v1.0.0 COMMIT=<full-commit> BUILD_TIME=<commit-time-in-UTC> scripts/build-release.sh
```

Official GitHub Actions and the exact Go version are pinned in
[dependency-pins.md](.github/dependency-pins.md).

See [README_zh.md](README_zh.md) for Chinese documentation.
