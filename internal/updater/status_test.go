package updater

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"testing"
)

func TestControlStatusReadsPinnedRuntimeAndExposesReadiness(t *testing.T) {
	service, _ := newTestService(t)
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
	var status StatusResponse
	decodeResponse(t, response, &status)
	if !status.Available || !status.UpdaterReady || status.CurrentVersion != "v1.0.0" || status.DesiredState != DesiredRunning || status.ActiveJob != nil || status.Agent.Available || len(status.Agent.Reasons) != 1 || status.Agent.Reasons[0] != "agent_release_unavailable" {
		t.Fatalf("unexpected direct status: %#v", status)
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

func TestControlStatusExposesReceiptBoundAgentVersion(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	direct := &directControlRuntime{currentVersion: "v1.2.0"}
	agent := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.1", ServerVersion: "v1.2.0"}}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(agent))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlStatusPath, `{}`, testControlToken, "")
	var status StatusResponse
	decodeResponse(t, response, &status)
	if status.CurrentVersion != "v1.2.0" || !status.Agent.Available || status.Agent.CurrentVersion != "v1.0.1" || len(status.Agent.Reasons) != 0 {
		t.Fatalf("unexpected receipt-bound status: %#v", status)
	}
}

type unavailableDirectRuntime struct{}

func (unavailableDirectRuntime) CurrentVersion(context.Context) (string, error) {
	return "", errors.New("unavailable")
}

func TestControlStatusFailsClosedWhenRuntimeVersionCannotBeRead(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(unavailableDirectRuntime{}))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlStatusPath, `{}`, testControlToken, "")
	if response.Code != http.StatusServiceUnavailable {
		t.Fatalf("unavailable runtime reported success: %d %s", response.Code, response.Body.String())
	}
}
