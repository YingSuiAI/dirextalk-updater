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
	if direct.CurrentVersion != "v1.2.3" {
		t.Fatalf("direct current version = %q", direct.CurrentVersion)
	}

	agentBody := `{"current_version":"v1.2.3","current_schema_version":2,"current_schema_compat_version":1,"client_version":"v1.0.0","agent_version":"v1.0.1","agent_minimum_server_version":"v1.2.0"}`
	agentRequest := httptest.NewRequest(http.MethodPost, "/_dirextalk/updater/v1/control/status", strings.NewReader(agentBody))
	agentRequest.Header.Set("X-Dirextalk-Control-Token", "control-token")
	agentRequest.Header.Set("Content-Type", "application/json")
	agentResponse := httptest.NewRecorder()
	service.Handler().ServeHTTP(agentResponse, agentRequest)
	if agentResponse.Code != http.StatusOK {
		t.Fatalf("Agent status: %d %s", agentResponse.Code, agentResponse.Body.String())
	}
}
