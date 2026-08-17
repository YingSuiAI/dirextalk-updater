# Dirextalk Updater

Dirextalk Updater is the root-owned host recovery and release boundary for the
Dirextalk split deployment. It remains available while application containers
restart, listens only on a Unix socket, and accepts no caller-owned shell,
Compose path, output directory, service, image, digest, repository, or URL.

The daemon has one production runtime: the receipt-bound split stack at
`/var/dirextalk-message-server/split`. It observes and repairs only the exact
Message Server, Agent, extension-runner, and core-runner identities recorded by
that installation. The three Agent services run one prepared `dirextalk/agent:vX.Y.Z`
release image in three containers; the protected runtime records the expected
formal version and source revision and the updater verifies both OCI labels.

Version 1 supports Ubuntu 22.04 and 24.04 on `linux/amd64`.

## Development

Normal development requires Go 1.24 or newer. Formal release assets use exactly
Go 1.24.13.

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
  "control_token_file": "/etc/dirextalk-updater/control-token",
  "watchdog_enabled": false
}
```

Unknown fields are rejected. The config and control-token files must be
root-owned regular non-symlink files with permissions exactly `0600`. Runtime
state uses restrictive atomic replacement. There is no state migration: the
daemon accepts only the current schema.
`watchdog_enabled` is root-owned configuration and defaults to `false`. With
the default, the daemon still serves explicit control/jobs and completes the
existing job recovery flow, but it never periodically observes services or
autonomously repairs/restarts them. Set it to `true` only when the host operator
explicitly authorizes the resident watchdog.

The split output directory must be root-owned mode `0700`; `.env`, `.manifest`,
and `.cleanup-receipt` must be root-owned regular files with mode `0400`. Their
identities and hashes must match the completed production receipt. The fixed
root-owned executables are:

- `/var/dirextalk-message-server/deploy/split-agent/scripts/update-agent-local.sh`
- `/var/dirextalk-message-server/deploy/split-agent/scripts/update-message-server-local.sh`
- `/var/dirextalk-message-server/deploy/split-agent/scripts/restart-agent-local.sh`

## Frozen Unix control API

The prefix is `/_dirextalk/updater/v1/`; every control route requires the
root-owned control token. The authenticated Message Server obtains centrally
authorized targets. The updater never discovers a release channel and never
contacts GitHub.

`POST /control/status` accepts exactly `{}`. It reports only the updater's own
availability/readiness, desired state, active job, and watchdog state. It does
not inspect or present Message Server or Agent versions:

```json
{
  "available": true,
  "updater_ready": true,
  "desired_state": "running",
  "watchdog": {
    "status": "healthy",
    "degraded": false,
    "cooldown_until": null,
    "last_observed_at": null,
    "error_code": ""
  }
}
```

While a job is active, `active_job` additionally contains `job_id`,
`component`, `status`, `current_version`, `target_version`, and
`service_available`. Component APIs own current/latest version presentation;
an unhealthy component therefore does not make updater status unavailable.

`POST /control/jobs` accepts exactly five fields:

```json
{
  "component": "agent",
  "target_version": "v1.0.2",
  "minimum_server_version": "v1.2.0",
  "idempotency_key": "2d4d8444-2b3d-4f8f-8503-910f58b5b1df",
  "confirm": "apply_release_change"
}
```

`component` is only `server` or `agent`. A server job requires
`minimum_server_version` to be the empty string. An Agent job requires a
canonical nonempty minimum supplied by the authenticated Message Server. After
acquiring the host mutation gate, the updater derives the current Agent version
from the exact protected receipt, environment, three container identities, and
shared image release identity without requiring the current Agent runners to
be healthy. This deliberately permits a broken runner to enter the canonical
recovery update. The updater separately re-inspects the exact receipt-bound,
healthy Message Server and rejects the Agent job unless that actual version
satisfies the stable minimum. A development-channel Message Server receipt is
valid for same-channel server updates, but cannot satisfy an Agent stable
minimum. Both targets must be canonical and newer than the receipt-bound
current component version.

The idempotency key binds component, target, and Agent minimum. Replay through
the same `/control/jobs` shape rotates only the per-job bearer. Job creation and
the `upgrading` desired state are one durable transaction, and only one job may
be active. No plan token, client version, release discovery, alternate replay
route, or compatibility request is accepted.

The server wrapper receives:

```text
/var/dirextalk-message-server/split <target-version>
```

The Agent wrapper receives:

```text
/var/dirextalk-message-server/split <target-version> <minimum-server-version>
```

The Agent wrapper owns the one-image, three-container recreation. Both wrappers
use exit `0` for success, `3` for an expected negative result before activation,
and `1` for an infrastructure failure. Each wrapper restores and verifies its
receipt-bound original version after a failed apply. When post-inspection confirms
that original version, the updater retries the complete update up to three total
attempts. After the third failure it records the job failed but keeps the verified
original release available in `running`; it enters `maintenance` only when neither
the target nor the original receipt-bound runtime can be safely verified. Exit `3`
remains a running expected-negative only when post-inspection finds the original
version. The updater does not back up, retain, or delete application images. After
health and receipt commit, the protected wrapper owns precise cleanup of its
unreferenced old image; neither the updater nor the wrapper may globally prune or
force-delete a shared image.

Agent runner health is relaxed only for pre-update admission. Every successful
Agent update, retry/rollback decision, and watchdog observation still requires
the full exact Message Server, Agent, extension-runner, and core-runner runtime
to pass its normal health inspection.

When root configuration explicitly sets `watchdog_enabled` to `true`, the
watchdog uses the same receipt-bound identities. It never discovers a release,
pulls `latest`, or expands repair scope. It repairs only while desired state is
`running`, on one five-minute ticker, after three failed observations, with at
most three attempts in ten minutes and a fifteen-minute degraded cooldown.
Docker events do not trigger additional reconciliations. The default is
disabled.

## Release assets

A stable `vX.Y.Z` tag runs CI on `ubuntu-24.04` with Go 1.24.13, performs two
reproducible static `linux/amd64` builds, and publishes exactly:

- `dirextalk-updater-linux-amd64`
- `dirextalk-updater-linux-amd64.sha256`
- `dirextalk-updater-release.json`

The manifest binds version, source commit, build time, supported OS,
architecture, Ubuntu version, asset name, and SHA-256. Installers resolve a
formal tagged release and verify the manifest and checksum; they never install
from a movable `latest` URL.

See [README_zh.md](README_zh.md) for Chinese documentation.
