package updater

import (
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
)

func TestControlStatusExposesOnlyUpdaterReadiness(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	direct := &directControlRuntime{currentVersion: "v1.2.0"}
	agent := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.1", ServerVersion: "v1.2.0"}, statusErr: errors.New("unavailable"), admissionErr: errors.New("unavailable")}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(agent))
	if err != nil {
		t.Fatal(err)
	}
	unauthorized := postJSON(t, service.Handler(), controlStatusPath, `{}`, "", "")
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("status without control token: %d %s", unauthorized.Code, unauthorized.Body.String())
	}
	unknown := postJSON(t, service.Handler(), controlStatusPath, `{"current_version":"v9.9.9"}`, testControlToken, "")
	if unknown.Code != http.StatusBadRequest {
		t.Fatalf("status accepted caller version: %d %s", unknown.Code, unknown.Body.String())
	}
	if null := postJSON(t, service.Handler(), controlStatusPath, `null`, testControlToken, ""); null.Code != http.StatusBadRequest {
		t.Fatalf("status accepted null: %d %s", null.Code, null.Body.String())
	}
	response := postJSON(t, service.Handler(), controlStatusPath, `{}`, testControlToken, "")
	if response.Code != http.StatusOK {
		t.Fatalf("status: %d %s", response.Code, response.Body.String())
	}
	wireBody := append([]byte(nil), response.Body.Bytes()...)
	var status StatusResponse
	decodeResponse(t, response, &status)
	if !status.Available || !status.UpdaterReady || status.DesiredState != DesiredRunning || status.ActiveJob != nil {
		t.Fatalf("unexpected direct status: %#v", status)
	}
	var wire map[string]json.RawMessage
	if err := json.Unmarshal(wireBody, &wire); err != nil {
		t.Fatal(err)
	}
	if _, exists := wire["current_version"]; exists {
		t.Fatalf("control status still presents the server version: %s", wireBody)
	}
	if _, exists := wire["agent"]; exists {
		t.Fatalf("control status still presents Agent state: %s", wireBody)
	}
	if direct.currentCalls != 0 {
		t.Fatalf("control status inspected the business runtime %d time(s)", direct.currentCalls)
	}
}

func TestControlStatusReportsActiveJobAsNotReady(t *testing.T) {
	service, _ := newTestService(t)
	created := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.3", "7e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	var ticket JobTicket
	decodeResponse(t, created, &ticket)
	response := postJSON(t, service.Handler(), controlStatusPath, `{}`, testControlToken, "")
	var status StatusResponse
	decodeResponse(t, response, &status)
	if status.UpdaterReady || status.ActiveJob == nil || status.ActiveJob.JobID != ticket.JobID || status.ActiveJob.Component != ComponentServer || status.ActiveJob.TargetVersion != "v1.0.3" {
		t.Fatalf("active job was not surfaced: %#v", status)
	}
}

func TestControlStatusReportsReadyWithoutReleaseSource(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(newTestDirectRuntime()))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlStatusPath, `{}`, testControlToken, "")
	var status StatusResponse
	decodeResponse(t, response, &status)
	if !status.UpdaterReady {
		t.Fatalf("release-source-free updater did not report ready: %#v", status)
	}
}
