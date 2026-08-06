package updater

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeAgentJobRuntime struct {
	mu           sync.Mutex
	status       AgentRuntimeStatus
	statusErr    error
	updateResult AgentUpdateResult
	updateErr    error
	updates      []AgentRelease
	inspectCalls chan struct{}
}

type recordingAgentHostRunner struct {
	name   string
	args   []string
	runErr error
}

func (runner *recordingAgentHostRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	runner.name = name
	runner.args = append([]string(nil), args...)
	return nil, runner.runErr
}

func (runtime *fakeAgentJobRuntime) Inspect(context.Context) (AgentRuntimeStatus, error) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if runtime.inspectCalls != nil {
		select {
		case runtime.inspectCalls <- struct{}{}:
		default:
		}
	}
	return runtime.status, runtime.statusErr
}

func (runtime *fakeAgentJobRuntime) Update(_ context.Context, release AgentRelease) (AgentUpdateResult, error) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	runtime.updates = append(runtime.updates, release)
	if runtime.updateResult == AgentUpdateSucceeded && runtime.updateErr == nil {
		runtime.status.CurrentVersion = release.Version
	}
	return runtime.updateResult, runtime.updateErr
}

func TestSplitAgentUpdatePassesBoundThreeArgumentContract(t *testing.T) {
	runner := &recordingAgentHostRunner{}
	runtime := &SplitAgentRuntime{
		outputDir: fixedSplitAgentOutputDir, updatePath: fixedSplitAgentUpdatePath,
		runner: runner, validateExecutable: func(name string) error {
			if name != fixedSplitAgentUpdatePath {
				t.Fatalf("validated update path = %q", name)
			}
			return nil
		},
	}
	release := AgentRelease{Version: "v1.0.1", MinimumServerVersion: "v1.1.1"}
	result, err := runtime.Update(context.Background(), release)
	if err != nil || result != AgentUpdateSucceeded {
		t.Fatalf("three-argument update failed: result=%v err=%v", result, err)
	}
	if runner.name != fixedSplitAgentUpdatePath || !reflect.DeepEqual(runner.args, []string{fixedSplitAgentOutputDir, "v1.0.1", "v1.1.1"}) {
		t.Fatalf("wrapper invocation = %q %q", runner.name, runner.args)
	}
}

func TestSplitAgentUpdateMapsWrapperExitContract(t *testing.T) {
	for _, test := range []struct {
		name       string
		exitCode   int
		wantResult AgentUpdateResult
		wantError  bool
	}{
		{name: "expected negative", exitCode: 3, wantResult: AgentUpdateNegative},
		{name: "infrastructure failure", exitCode: 1, wantResult: AgentUpdateFailed, wantError: true},
		{name: "invalid wrapper contract", exitCode: 2, wantResult: AgentUpdateFailed, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			command := exec.Command("sh", "-c", fmt.Sprintf("exit %d", test.exitCode))
			runErr := command.Run()
			if runErr == nil {
				t.Fatal("exit fixture unexpectedly succeeded")
			}
			runner := &recordingAgentHostRunner{runErr: runErr}
			runtime := &SplitAgentRuntime{
				outputDir: fixedSplitAgentOutputDir, updatePath: fixedSplitAgentUpdatePath,
				runner: runner, validateExecutable: func(string) error { return nil },
			}
			result, err := runtime.Update(context.Background(), AgentRelease{Version: "v1.0.1", MinimumServerVersion: "v1.1.1"})
			if result != test.wantResult || (err != nil) != test.wantError {
				t.Fatalf("exit %d mapped to result=%v err=%v", test.exitCode, result, err)
			}
		})
	}
}

func TestExecAgentHostCommandRunnerKillsWrapperProcessGroupOnCancellation(t *testing.T) {
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	marker := filepath.Join(dir, "orphan-ran")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := (execAgentHostCommandRunner{}).Run(ctx, "sh", "-c", `(sleep 0.2; printf x >"$2") & printf r >"$1"; wait`, "sh", ready, marker)
		done <- err
	}()
	deadline := time.Now().Add(time.Second)
	for {
		if _, err := os.Stat(ready); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wrapper process group did not start")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wrapper error = %v", err)
	}
	time.Sleep(300 * time.Millisecond)
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("wrapper child survived process-group cancellation: %v", err)
	}
}

func TestAgentControlRequestsRejectNullPartialAndInfrastructureFields(t *testing.T) {
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}}
	service, err := NewService(NewStateStore(filepath.Join(t.TempDir(), "state.json")), testControlToken, WithAgentJobRuntime(runtime))
	if err != nil {
		t.Fatal(err)
	}
	validStatus := map[string]any{
		"current_version": "v1.2.0", "current_schema_version": 2,
		"current_schema_compat_version": 1, "client_version": "v1.0.0",
		"agent_version": "v1.1.0", "agent_minimum_server_version": "v1.1.5",
	}
	for field := range validStatus {
		body := make(map[string]any, len(validStatus))
		for key, value := range validStatus {
			body[key] = value
		}
		body[field] = nil
		encoded, _ := json.Marshal(body)
		response := postJSON(t, service.Handler(), controlStatusPath, string(encoded), testControlToken, "")
		if response.Code != http.StatusBadRequest {
			t.Fatalf("status accepted null %s: %d %s", field, response.Code, response.Body.String())
		}
	}
	for _, missing := range []string{"agent_version", "agent_minimum_server_version"} {
		body := make(map[string]any, len(validStatus)-1)
		for key, value := range validStatus {
			if key != missing {
				body[key] = value
			}
		}
		encoded, _ := json.Marshal(body)
		response := postJSON(t, service.Handler(), controlStatusPath, string(encoded), testControlToken, "")
		if response.Code != http.StatusBadRequest {
			t.Fatalf("status accepted missing %s: %d %s", missing, response.Code, response.Body.String())
		}
	}
	statusWithInfrastructure := `{"current_version":"v1.2.0","current_schema_version":2,"current_schema_compat_version":1,"client_version":"v1.0.0","agent_version":"v1.1.0","agent_minimum_server_version":"v1.1.5","image":"docker.io/attacker"}`
	if response := postJSON(t, service.Handler(), controlStatusPath, statusWithInfrastructure, testControlToken, ""); response.Code != http.StatusBadRequest {
		t.Fatalf("status accepted infrastructure field: %d %s", response.Code, response.Body.String())
	}
	for _, field := range []string{"plan_token", "idempotency_key", "confirm"} {
		body := map[string]any{
			"plan_token": "opaque-plan", "idempotency_key": "3e4d8444-2b3d-4f8f-8503-910f58b5b1df", "confirm": applyConfirmation,
		}
		body[field] = nil
		encoded, _ := json.Marshal(body)
		response := postJSON(t, service.Handler(), controlJobsPath, string(encoded), testControlToken, "")
		if response.Code != http.StatusBadRequest {
			t.Fatalf("job accepted null %s: %d %s", field, response.Code, response.Body.String())
		}
	}
}

func TestLegacyStatusIssuesOnlyOpaqueAgentPlanAndUsesServerGate(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{
		CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0",
	}}
	service, err := NewService(store, testControlToken, WithAgentJobRuntime(runtime))
	if err != nil {
		t.Fatal(err)
	}
	body := `{"current_version":"v1.2.0","current_schema_version":2,"current_schema_compat_version":1,"client_version":"v999.0.0","agent_version":"v1.1.0","agent_minimum_server_version":"v1.1.5"}`
	response := postJSON(t, service.Handler(), controlStatusPath, body, testControlToken, "")
	if response.Code != http.StatusOK {
		t.Fatalf("Agent status: %d %s", response.Code, response.Body.String())
	}
	var status LegacyStatusResponse
	decodeResponse(t, response, &status)
	if !status.Agent.UpdateAvailable || len(status.Operations) != 1 || status.Operations[0].Kind != "agent_upgrade" || status.Operations[0].TargetVersion != "v1.1.0" || status.Operations[0].PlanToken == "" {
		t.Fatalf("unexpected Agent release status: %#v", status)
	}
	raw, _ := json.Marshal(status)
	for _, forbidden := range []string{"docker.io", "sha256:", fixedSplitAgentOutputDir, fixedSplitAgentUpdatePath} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("Agent status exposed infrastructure %q: %s", forbidden, raw)
		}
	}

	runtime.status.ServerVersion = "v1.1.4"
	response = postJSON(t, service.Handler(), controlStatusPath, body, testControlToken, "")
	decodeResponse(t, response, &status)
	if status.Agent.UpdateAvailable || len(status.Operations) != 0 {
		t.Fatalf("client version bypassed message-server gate: %#v", status)
	}
}

func TestOpaqueAgentPlanQueuesAndExecutesFixedRuntimeUpdate(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{
		CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0",
	}, updateResult: AgentUpdateSucceeded}
	engine := NewJobEngine(store, nil)
	engine.SetAgentRuntime(runtime)
	service, err := NewService(store, testControlToken, WithAgentJobRuntime(runtime), WithJobEngine(engine))
	if err != nil {
		t.Fatal(err)
	}
	statusResponse := postJSON(t, service.Handler(), controlStatusPath, `{"current_version":"v1.2.0","current_schema_version":2,"current_schema_compat_version":1,"client_version":"v0.0.1","agent_version":"v1.1.0","agent_minimum_server_version":"v1.1.5"}`, testControlToken, "")
	var status LegacyStatusResponse
	decodeResponse(t, statusResponse, &status)
	planToken := status.Operations[0].PlanToken
	for _, extra := range []string{`,"target_version":""`, `,"client_version":""`, `,"image":"docker.io/attacker"`} {
		invalid := `{"plan_token":"` + planToken + `","idempotency_key":"3e4d8444-2b3d-4f8f-8503-910f58b5b1df","confirm":"apply_release_change"` + extra + `}`
		if response := postJSON(t, service.Handler(), controlJobsPath, invalid, testControlToken, ""); response.Code != http.StatusBadRequest {
			t.Fatalf("Agent job accepted extra infrastructure field %q: %d %s", extra, response.Code, response.Body.String())
		}
	}
	jobResponse := postJSON(t, service.Handler(), controlJobsPath, `{"plan_token":"`+planToken+`","idempotency_key":"3e4d8444-2b3d-4f8f-8503-910f58b5b1df","confirm":"apply_release_change"}`, testControlToken, "")
	if jobResponse.Code != http.StatusAccepted {
		t.Fatalf("queue Agent job: %d %s", jobResponse.Code, jobResponse.Body.String())
	}
	var ticket JobTicket
	decodeResponse(t, jobResponse, &ticket)
	if err := engine.RunActive(context.Background()); err != nil {
		t.Fatalf("execute Agent job: %v", err)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job := state.Jobs[ticket.JobID]
	if job.Status != JobSucceeded || job.CurrentVersion != "v1.1.0" || job.AgentRelease == nil || len(runtime.updates) != 1 || runtime.updates[0] != (AgentRelease{Version: "v1.1.0", MinimumServerVersion: "v1.1.5"}) {
		t.Fatalf("Agent job did not close successfully: job=%#v updates=%v", job, runtime.updates)
	}
}

func TestFirstAgentApplyCancelsRepairThenInspectsAndCommits(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	inspectCalls := make(chan struct{}, 2)
	runtime := &fakeAgentJobRuntime{
		status:       AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"},
		inspectCalls: inspectCalls,
	}
	gate := NewHostOperationGate()
	service, err := NewService(store, testControlToken, WithAgentJobRuntime(runtime), WithHostOperationGate(gate))
	if err != nil {
		t.Fatal(err)
	}
	statusResponse := postJSON(t, service.Handler(), controlStatusPath, `{"current_version":"v1.2.0","current_schema_version":2,"current_schema_compat_version":1,"client_version":"v1.0.0","agent_version":"v1.1.0","agent_minimum_server_version":"v1.1.5"}`, testControlToken, "")
	var status LegacyStatusResponse
	decodeResponse(t, statusResponse, &status)
	planToken := status.Operations[0].PlanToken
	<-inspectCalls

	repairCtx, releaseRepair := gate.BeginRepair(context.Background())
	request := httptest.NewRequest(http.MethodPost, controlJobsPath, strings.NewReader(`{"plan_token":"`+planToken+`","idempotency_key":"4e4d8444-2b3d-4f8f-8503-910f58b5b1df","confirm":"apply_release_change"}`))
	request.Header.Set(controlTokenHeader, testControlToken)
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		service.Handler().ServeHTTP(response, request)
		close(done)
	}()
	select {
	case <-repairCtx.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("first Agent apply did not cancel the active repair")
	}
	select {
	case <-inspectCalls:
		t.Fatal("Agent runtime was inspected before the cancelled repair released the host gate")
	default:
	}
	select {
	case <-done:
		t.Fatal("Agent job committed before the cancelled repair released the host gate")
	default:
	}
	releaseRepair()
	select {
	case <-inspectCalls:
	case <-time.After(2 * time.Second):
		t.Fatal("Agent runtime was not inspected after the repair released the host gate")
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Agent apply did not finish after the repair released the host gate")
	}
	if response.Code != http.StatusAccepted {
		t.Fatalf("Agent apply failed: %d %s", response.Code, response.Body.String())
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state.DesiredState != DesiredUpgrading || countActiveJobs(state) != 1 {
		t.Fatalf("Agent job was not committed after runtime inspection: %#v", state)
	}
}

func TestAgentApplyReplayDoesNotCancelRepair(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}}
	gate := NewHostOperationGate()
	service, err := NewService(store, testControlToken, WithAgentJobRuntime(runtime), WithHostOperationGate(gate))
	if err != nil {
		t.Fatal(err)
	}
	statusResponse := postJSON(t, service.Handler(), controlStatusPath, `{"current_version":"v1.2.0","current_schema_version":2,"current_schema_compat_version":1,"client_version":"v1.0.0","agent_version":"v1.1.0","agent_minimum_server_version":"v1.1.5"}`, testControlToken, "")
	var status LegacyStatusResponse
	decodeResponse(t, statusResponse, &status)
	planToken := status.Operations[0].PlanToken
	const idempotencyKey = "5e4d8444-2b3d-4f8f-8503-910f58b5b1df"
	body := `{"plan_token":"` + planToken + `","idempotency_key":"` + idempotencyKey + `","confirm":"apply_release_change"}`
	first := postJSON(t, service.Handler(), controlJobsPath, body, testControlToken, "")
	var firstTicket JobTicket
	decodeResponse(t, first, &firstTicket)
	if err := store.Update(context.Background(), func(state *RuntimeState) error {
		job := state.Jobs[firstTicket.JobID]
		job.Status = JobSucceeded
		job.CurrentStep = JobStepComplete
		job.CompletedSteps = executionTotalSteps
		job.CurrentHop = job.TotalHops
		job.CurrentVersion = job.TargetVersion
		job.ServiceAvailable = true
		job.LastSafeVersion = job.TargetVersion
		state.Jobs[job.ID] = job
		state.DesiredState = DesiredRunning
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	repairCtx, releaseRepair := gate.BeginRepair(context.Background())
	replay := postJSON(t, service.Handler(), controlJobsPath, body, testControlToken, "")
	if replay.Code != http.StatusAccepted {
		releaseRepair()
		t.Fatalf("Agent replay failed: %d %s", replay.Code, replay.Body.String())
	}
	var replayTicket JobTicket
	decodeResponse(t, replay, &replayTicket)
	if replayTicket.JobID != firstTicket.JobID || replayTicket.JobToken == firstTicket.JobToken {
		releaseRepair()
		t.Fatalf("Agent replay did not rotate the persisted job ticket: first=%#v replay=%#v", firstTicket, replayTicket)
	}
	select {
	case <-repairCtx.Done():
		releaseRepair()
		t.Fatal("Agent idempotent replay cancelled the active repair")
	default:
	}
	releaseRepair()
}

func TestProtectedAgentPathRejectsWritableOwnedAndSymlinkParents(t *testing.T) {
	writableDir, err := os.MkdirTemp("/tmp", "dirextalk-agent-writable-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(writableDir)
	if err := os.Chmod(writableDir, 0o777); err != nil {
		t.Fatal(err)
	}
	ownedDir, err := os.MkdirTemp(".", ".dirextalk-agent-owned-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(ownedDir)
	ownedDir, err = filepath.Abs(ownedDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(writableDir, "update.sh"), filepath.Join(ownedDir, "update.sh")} {
		if err := os.WriteFile(path, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for name, path := range map[string]string{
		"world writable": filepath.Join(writableDir, "update.sh"),
		"non-root owned": filepath.Join(ownedDir, "update.sh"),
		"symlink parent": "/proc/self/fd/update.sh",
	} {
		t.Run(name, func(t *testing.T) {
			if err := validateRootExecutable(path); err == nil {
				t.Fatalf("unsafe parent chain accepted: %s", path)
			}
		})
	}
}

func TestAgentInfrastructureFailureRecordsVerifiedRollback(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{
		CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0",
	}, updateResult: AgentUpdateFailed, updateErr: errors.New("exit status 1")}
	planToken := "agent-plan"
	planHash := tokenHash(planToken)
	jobID := "job_agent"
	state := NewRuntimeState()
	now := time.Now().UTC()
	state.AgentPlans[planHash] = AgentPlan{CurrentVersion: "v1.0.0", Release: AgentRelease{Version: "v1.1.0", MinimumServerVersion: "v1.1.5"}, ExpiresAt: now.Add(time.Hour)}
	state.Jobs[jobID] = Job{ID: jobID, Status: JobQueued, AgentRelease: &AgentRelease{Version: "v1.1.0", MinimumServerVersion: "v1.1.5"}, AgentPlanTokenHash: planHash, BearerTokenHashes: []string{tokenHash("bearer")}, IdempotencyKey: "request-agent", CurrentVersion: "v1.0.0", TargetVersion: "v1.1.0", CurrentStep: JobStepValidate, TotalSteps: executionTotalSteps, TotalHops: 1, ServiceAvailable: true, LastSafeVersion: "v1.0.0", CreatedAt: now, UpdatedAt: now}
	state.Idempotency["request-agent"] = jobID
	state.DesiredState = DesiredUpgrading
	if err := store.Save(context.Background(), state); err != nil {
		t.Fatal(err)
	}
	engine := NewJobEngine(store, nil)
	engine.SetAgentRuntime(runtime)
	if err := engine.RunActive(context.Background()); err == nil {
		t.Fatal("Agent infrastructure failure was hidden")
	}
	loaded, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job := loaded.Jobs[jobID]
	if job.Status != JobRolledBack || !job.ServiceAvailable || loaded.DesiredState != DesiredRunning || job.ErrorCode != "agent_update_failed" {
		t.Fatalf("verified Agent rollback was not recorded: %#v", job)
	}
}
