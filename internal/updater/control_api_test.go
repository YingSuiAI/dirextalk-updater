package updater

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testControlToken = "test-control-token"

func TestControlJobRequiresAuthAndExactlyCurrentFields(t *testing.T) {
	service, _ := newTestService(t)
	valid := directJobRequest("v1.0.3", "2d4d8444-2b3d-4f8f-8503-910f58b5b1df")
	if response := postJSON(t, service.Handler(), controlJobsPath, valid, "", ""); response.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized job accepted: %d %s", response.Code, response.Body.String())
	}
	for _, field := range []string{"plan_token", "client_version", "shell", "image", "digest", "url"} {
		body := strings.TrimSuffix(valid, "}") + `,"` + field + `":"attacker"}`
		response := postJSON(t, service.Handler(), controlJobsPath, body, testControlToken, "")
		if response.Code != http.StatusBadRequest || !strings.Contains(response.Body.String(), "unknown field") {
			t.Fatalf("%s accepted: %d %s", field, response.Code, response.Body.String())
		}
	}
	for _, body := range []string{
		`{"component":"server","target_version":"v1.0.3","idempotency_key":"2d4d8444-2b3d-4f8f-8503-910f58b5b1df","confirm":"apply_release_change"}`,
		`{"component":"server","target_version":"v1.0.3","minimum_server_version":"v1.0.0","idempotency_key":"2d4d8444-2b3d-4f8f-8503-910f58b5b1df","confirm":"apply_release_change"}`,
		`{"component":"database","target_version":"v1.0.3","minimum_server_version":"","idempotency_key":"2d4d8444-2b3d-4f8f-8503-910f58b5b1df","confirm":"apply_release_change"}`,
	} {
		if response := postJSON(t, service.Handler(), controlJobsPath, body, testControlToken, ""); response.Code != http.StatusBadRequest {
			t.Fatalf("invalid job accepted: %s -> %d %s", body, response.Code, response.Body.String())
		}
	}
}

func TestCurrentJobPersistsComponentAndHashesBearer(t *testing.T) {
	service, store := newTestService(t)
	response := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.3", "3e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	var ticket JobTicket
	decodeResponse(t, response, &ticket)
	data, err := os.ReadFile(store.Path())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte(ticket.JobToken)) || bytes.Contains(data, []byte("plan_token")) || bytes.Contains(data, []byte("client_version")) {
		t.Fatalf("state contains bearer or superseded contract fields: %s", data)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if job := state.Jobs[ticket.JobID]; job.Component != ComponentServer || job.DirectRelease == nil {
		t.Fatalf("current server job not persisted: %#v", job)
	}
}

func TestJobIdempotencyBindsComponentTargetAndMinimum(t *testing.T) {
	service, _ := newTestService(t)
	const key = "4e4d8444-2b3d-4f8f-8503-910f58b5b1df"
	first := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.3", key), testControlToken, "")
	var firstTicket JobTicket
	decodeResponse(t, first, &firstTicket)
	replay := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.3", key), testControlToken, "")
	var replayTicket JobTicket
	decodeResponse(t, replay, &replayTicket)
	if replayTicket.JobID != firstTicket.JobID || replayTicket.JobToken == firstTicket.JobToken {
		t.Fatalf("idempotent replay did not rotate ticket: %#v %#v", firstTicket, replayTicket)
	}
	conflict := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.4", key), testControlToken, "")
	if conflict.Code != http.StatusConflict {
		t.Fatalf("changed target replay accepted: %d %s", conflict.Code, conflict.Body.String())
	}
	componentConflict := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.0.3", "v1.0.0", key), testControlToken, "")
	if componentConflict.Code != http.StatusConflict {
		t.Fatalf("changed component replay accepted: %d %s", componentConflict.Code, componentConflict.Body.String())
	}

	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	agentRuntime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}}
	directRuntime := &directControlRuntime{currentVersion: "v1.2.0"}
	agentService, err := NewService(store, testControlToken, WithDirectJobRuntime(directRuntime), WithAgentJobRuntime(agentRuntime))
	if err != nil {
		t.Fatal(err)
	}
	const agentKey = "5e4d8444-2b3d-4f8f-8503-910f58b5b1df"
	createdAgent := postJSON(t, agentService.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.0", agentKey), testControlToken, "")
	if createdAgent.Code != http.StatusAccepted {
		t.Fatalf("create Agent job: %d %s", createdAgent.Code, createdAgent.Body.String())
	}
	minimumConflict := postJSON(t, agentService.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.1", agentKey), testControlToken, "")
	if minimumConflict.Code != http.StatusConflict {
		t.Fatalf("changed Agent minimum replay accepted: %d %s", minimumConflict.Code, minimumConflict.Body.String())
	}
}

func TestPublicJobSupportsBrowserCORSPreflight(t *testing.T) {
	service, _ := newTestService(t)
	request := httptest.NewRequest(http.MethodOptions, publicJobsPrefix+"job_browser", nil)
	response := httptest.NewRecorder()
	service.Handler().ServeHTTP(response, request)
	if response.Code != http.StatusNoContent || response.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("unexpected CORS preflight: %d %#v", response.Code, response.Header())
	}
}

func TestPublicJobHasComponentAndNoRemovedOperationRoute(t *testing.T) {
	service, _ := newTestService(t)
	created := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.3", "8e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	var ticket JobTicket
	decodeResponse(t, created, &ticket)
	request := httptest.NewRequest(http.MethodGet, ticket.StatusURL, nil)
	request.Header.Set("Authorization", "Bearer "+ticket.JobToken)
	response := httptest.NewRecorder()
	service.Handler().ServeHTTP(response, request)
	var job publicJob
	decodeResponse(t, response, &job)
	if job.Component != ComponentServer {
		t.Fatalf("public job component = %q", job.Component)
	}
	removed := postJSON(t, service.Handler(), ticket.StatusURL+"/restart", `{}`, "", ticket.JobToken)
	if removed.Code != http.StatusNotFound {
		t.Fatalf("removed operation route remains reachable: %d %s", removed.Code, removed.Body.String())
	}
}

func newTestService(t *testing.T) (*Service, *StateStore) {
	t.Helper()
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(newTestDirectRuntime()))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return service, store
}

func newTestDirectRuntime() *directControlRuntime {
	return &directControlRuntime{currentVersion: "v1.0.0"}
}

func directJobRequest(target, idempotencyKey string) string {
	return `{"component":"server","target_version":"` + target + `","minimum_server_version":"","idempotency_key":"` + idempotencyKey + `","confirm":"apply_release_change"}`
}

func agentJobRequest(target, minimum, idempotencyKey string) string {
	return `{"component":"agent","target_version":"` + target + `","minimum_server_version":"` + minimum + `","idempotency_key":"` + idempotencyKey + `","confirm":"apply_release_change"}`
}

func seedQueuedDirectExecutionJob(t *testing.T) (*StateStore, string) {
	t.Helper()
	store := NewStateStore(filepath.Join(t.TempDir(), "runtime.json"))
	state := NewRuntimeState()
	now := time.Now().UTC()
	target := DirectRelease{Version: "v1.0.3"}
	job := Job{ID: "job_direct_execution", Component: ComponentServer, Status: JobQueued, DirectRelease: &target, BearerTokenHashes: []string{tokenHash("bearer")}, IdempotencyKey: "direct-execution-test", CurrentVersion: "v1.0.0", TargetVersion: target.Version, CurrentStep: JobStepValidate, TotalSteps: executionTotalSteps, TotalHops: 1, ServiceAvailable: true, LastSafeVersion: "v1.0.0", CreatedAt: now, UpdatedAt: now}
	state.Jobs[job.ID], state.Idempotency[job.IdempotencyKey], state.DesiredState = job, job.ID, DesiredUpgrading
	if err := store.Save(context.Background(), state); err != nil {
		t.Fatal(err)
	}
	return store, job.ID
}

func seedQueuedExecutionJob(t *testing.T) (*StateStore, string) {
	return seedQueuedDirectExecutionJob(t)
}

func postJSON(t *testing.T, handler http.Handler, path, body, controlToken, bearer string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if controlToken != "" {
		request.Header.Set(controlTokenHeader, controlToken)
	}
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	return response
}

func decodeResponse(t *testing.T, response *httptest.ResponseRecorder, target any) {
	t.Helper()
	if response.Code != http.StatusAccepted && response.Code != http.StatusOK {
		t.Fatalf("unexpected response: %d %s", response.Code, response.Body.String())
	}
	decoder := json.NewDecoder(response.Body)
	if err := decoder.Decode(target); err != nil && err != io.EOF {
		t.Fatalf("decode response: %v", err)
	}
}
