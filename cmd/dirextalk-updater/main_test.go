package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/YingSuiAI/dirextalk-updater/internal/updater"
)

type productionRuntimeFixture struct{}

func (productionRuntimeFixture) CurrentVersion(context.Context) (string, error) {
	return "v1.2.3", nil
}

func (productionRuntimeFixture) UpdateDirect(context.Context, updater.DirectRelease) (updater.DirectUpdateResult, error) {
	return updater.DirectUpdateSucceeded, nil
}

func (productionRuntimeFixture) Inspect(context.Context) (updater.AgentRuntimeStatus, error) {
	return updater.AgentRuntimeStatus{CurrentVersion: "v1.0.1", ServerVersion: "v1.2.3"}, nil
}

func (productionRuntimeFixture) InspectForUpdate(context.Context) (updater.AgentRuntimeStatus, error) {
	return updater.AgentRuntimeStatus{CurrentVersion: "v1.0.1", ServerVersion: "v1.2.3"}, nil
}

func (productionRuntimeFixture) Update(context.Context, updater.AgentRelease) (updater.AgentUpdateResult, error) {
	return updater.AgentUpdateSucceeded, nil
}

func TestProductionServiceRegistersDirectAndAgentRuntimes(t *testing.T) {
	store := updater.NewStateStore(filepath.Join(t.TempDir(), "runtime.json"))
	service, _, err := newProductionService(store, "control-token", productionRuntimeFixture{})
	if err != nil {
		t.Fatal(err)
	}

	directRequest := httptest.NewRequest(http.MethodPost, "/_dirextalk/updater/v1/control/status", strings.NewReader(`{}`))
	directRequest.Header.Set("X-Dirextalk-Control-Token", "control-token")
	directRequest.Header.Set("Content-Type", "application/json")
	directResponse := httptest.NewRecorder()
	service.Handler().ServeHTTP(directResponse, directRequest)
	if directResponse.Code != http.StatusOK {
		t.Fatalf("direct status: %d %s", directResponse.Code, directResponse.Body.String())
	}
	var direct updater.StatusResponse
	if err := json.Unmarshal(directResponse.Body.Bytes(), &direct); err != nil {
		t.Fatal(err)
	}
	if !direct.Available || !direct.UpdaterReady {
		t.Fatalf("updater status = %#v", direct)
	}
	var wire map[string]json.RawMessage
	if err := json.Unmarshal(directResponse.Body.Bytes(), &wire); err != nil {
		t.Fatal(err)
	}
	if _, exists := wire["current_version"]; exists {
		t.Fatalf("updater status presented a component version: %s", directResponse.Body.String())
	}

	agentRequest := httptest.NewRequest(http.MethodPost, "/_dirextalk/updater/v1/control/jobs", strings.NewReader(`{"component":"agent","target_version":"v1.0.2","minimum_server_version":"v1.2.0","idempotency_key":"2d4d8444-2b3d-4f8f-8503-910f58b5b1df","confirm":"apply_release_change"}`))
	agentRequest.Header.Set("X-Dirextalk-Control-Token", "control-token")
	agentRequest.Header.Set("Content-Type", "application/json")
	agentResponse := httptest.NewRecorder()
	service.Handler().ServeHTTP(agentResponse, agentRequest)
	if agentResponse.Code != http.StatusAccepted {
		t.Fatalf("Agent runtime was not registered: %d %s", agentResponse.Code, agentResponse.Body.String())
	}
}

func TestSuppressDisabledWatchdogPreservesDesiredState(t *testing.T) {
	store := updater.NewStateStore(filepath.Join(t.TempDir(), "runtime.json"))
	if err := store.Update(context.Background(), func(state *updater.RuntimeState) error {
		state.DesiredState = updater.DesiredMaintenance
		state.Watchdog.Status = updater.WatchdogHealthy
		return nil
	}); err != nil {
		t.Fatalf("seed state: %v", err)
	}
	if err := suppressDisabledWatchdog(context.Background(), false, store); err != nil {
		t.Fatalf("suppress disabled watchdog: %v", err)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("load state: %v", err)
	}
	if state.DesiredState != updater.DesiredMaintenance || state.Watchdog.Status != updater.WatchdogSuppressed {
		t.Fatalf("disabled watchdog changed desired state or remained active: %#v", state)
	}
}

func TestSuppressDisabledWatchdogLeavesEnabledWatchdogStateUntouched(t *testing.T) {
	store := updater.NewStateStore(filepath.Join(t.TempDir(), "runtime.json"))
	if err := store.Update(context.Background(), func(state *updater.RuntimeState) error {
		state.Watchdog.Status = updater.WatchdogHealthy
		return nil
	}); err != nil {
		t.Fatalf("seed state: %v", err)
	}
	if err := suppressDisabledWatchdog(context.Background(), true, store); err != nil {
		t.Fatalf("preserve enabled watchdog: %v", err)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatalf("load state: %v", err)
	}
	if state.Watchdog.Status != updater.WatchdogHealthy {
		t.Fatalf("explicitly enabled watchdog state was suppressed: %#v", state.Watchdog)
	}
}
