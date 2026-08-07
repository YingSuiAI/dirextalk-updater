package updater

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStateStoreAtomicallyReplacesPrivateCurrentState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store := NewStateStore(path)
	state := NewRuntimeState()
	state.Watchdog.Status = WatchdogHealthy
	if err := store.Save(context.Background(), state); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("state mode = %o", info.Mode().Perm())
	}
	loaded, err := store.Load(context.Background())
	if err != nil || loaded.SchemaVersion != RuntimeStateSchemaVersion || loaded.DesiredState != DesiredRunning {
		t.Fatalf("load current state: %#v err=%v", loaded, err)
	}
}

func TestStateRejectsOldSchemaAndSupersededFields(t *testing.T) {
	for name, data := range map[string]string{
		"old schema":  `{"schema_version":7,"desired_state":"running","watchdog":{"status":"unknown"}}`,
		"plans":       `{"schema_version":8,"desired_state":"running","watchdog":{"status":"unknown"},"plans":{}}`,
		"agent plans": `{"schema_version":8,"desired_state":"running","watchdog":{"status":"unknown"},"agent_plans":{}}`,
		"discovery":   `{"schema_version":8,"desired_state":"running","watchdog":{"status":"unknown"},"discovery":{"status":"unknown"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "state.json")
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := NewStateStore(path).Load(context.Background()); err == nil {
				t.Fatalf("superseded state accepted: %s", data)
			}
		})
	}
}

func TestRuntimeStateValidatesCurrentComponentBoundary(t *testing.T) {
	now := time.Now().UTC()
	state := NewRuntimeState()
	job := Job{ID: "job_server", Component: ComponentServer, Status: JobQueued, DirectRelease: &DirectRelease{Version: "v1.1.0"}, BearerTokenHashes: []string{tokenHash("bearer")}, IdempotencyKey: "request-server", CurrentVersion: "v1.0.0", TargetVersion: "v1.1.0", CurrentStep: JobStepValidate, TotalSteps: executionTotalSteps, TotalHops: 1, ServiceAvailable: true, LastSafeVersion: "v1.0.0", CreatedAt: now, UpdatedAt: now}
	state.Jobs[job.ID], state.Idempotency[job.IdempotencyKey], state.DesiredState = job, job.ID, DesiredUpgrading
	if err := state.normalizeAndValidate(); err != nil {
		t.Fatalf("valid current state rejected: %v", err)
	}
	job.Component = ComponentAgent
	state.Jobs[job.ID] = job
	if err := state.normalizeAndValidate(); err == nil || !strings.Contains(err.Error(), "server release boundary") {
		t.Fatalf("cross-component job accepted: %v", err)
	}
}
