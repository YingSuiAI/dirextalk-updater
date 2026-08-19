package updater

import (
	"context"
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
	mu                sync.Mutex
	status            AgentRuntimeStatus
	statusErr         error
	admissionErr      error
	postInspectErr    error
	postUpdateVersion string
	updateResult      AgentUpdateResult
	updateErr         error
	updates           []AgentRelease
}

func (runtime *fakeAgentJobRuntime) InspectForUpdate(context.Context) (AgentRuntimeStatus, error) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	return runtime.status, runtime.admissionErr
}

func (runtime *fakeAgentJobRuntime) Inspect(context.Context) (AgentRuntimeStatus, error) {
	runtime.mu.Lock()
	defer runtime.mu.Unlock()
	if len(runtime.updates) > 0 && runtime.postInspectErr != nil {
		return runtime.status, runtime.postInspectErr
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
	if runtime.postUpdateVersion != "" {
		runtime.status.CurrentVersion = runtime.postUpdateVersion
	}
	return runtime.updateResult, runtime.updateErr
}

type recordingAgentHostRunner struct {
	name   string
	args   []string
	output []byte
	runErr error
}

type queuedAgentHostRunner struct {
	outputs [][]byte
	calls   int
}

func (runner *queuedAgentHostRunner) Run(_ context.Context, _ string, _ ...string) ([]byte, error) {
	if runner.calls >= len(runner.outputs) {
		return nil, fmt.Errorf("unexpected host command %d", runner.calls)
	}
	output := runner.outputs[runner.calls]
	runner.calls++
	return output, nil
}

func (runner *recordingAgentHostRunner) Run(_ context.Context, name string, args ...string) ([]byte, error) {
	runner.name = name
	runner.args = append([]string(nil), args...)
	return runner.output, runner.runErr
}

func TestSplitRuntimeUsesDistinctStableAgentAndServerVersionContracts(t *testing.T) {
	runner := &recordingAgentHostRunner{output: []byte("dev1.2.3|aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n")}
	runtime := &SplitAgentRuntime{runner: runner}
	if version, err := runtime.inspectServerImageVersion(context.Background(), "sha256:image", "dev1.2.3", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"); err != nil || version != "dev1.2.3" {
		t.Fatalf("development server image version rejected: version=%q err=%v", version, err)
	}
	if _, err := runtime.inspectStableImageVersion(context.Background(), "sha256:image", "dev1.2.3", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"); err == nil {
		t.Fatal("development version was accepted for an Agent image")
	}
}

func TestSplitRuntimeAcceptsVersionTagWithExpectedReleaseIdentity(t *testing.T) {
	const (
		imageRef = "docker.io/dirextalk/agent:v1.0.72"
		version  = "v1.0.72"
		revision = "90b065df5c042e1f75dd3fab36876e8e47953d00"
		imageID  = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	runner := &queuedAgentHostRunner{outputs: [][]byte{
		[]byte("agent-id|" + imageRef + "|" + imageID + "|running|healthy\n"),
		[]byte("extension-id|" + imageRef + "|" + imageID + "|running|healthy\n"),
		[]byte("core-id|" + imageRef + "|" + imageID + "|running|healthy\n"),
		[]byte(version + "|" + revision + "\n"),
	}}
	runtime := &SplitAgentRuntime{runner: runner}
	ids := map[string]string{"agent": "agent-id", "extension-runner": "extension-id", "core-runner": "core-id"}
	got, err := runtime.inspectAgentContainers(context.Background(), imageRef, version, revision, ids)
	if err != nil || got != version || runner.calls != len(runner.outputs) {
		t.Fatalf("version-tagged runtime: version=%q calls=%d err=%v", got, runner.calls, err)
	}
}

func TestSplitRuntimeUpdateAdmissionAcceptsUnhealthyProtectedRunners(t *testing.T) {
	const (
		imageRef = "docker.io/dirextalk/agent:v1.0.72"
		version  = "v1.0.72"
		revision = "90b065df5c042e1f75dd3fab36876e8e47953d00"
		imageID  = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	runner := &queuedAgentHostRunner{outputs: [][]byte{
		[]byte("agent-id|" + imageRef + "|" + imageID + "|running|healthy\n"),
		[]byte("extension-id|" + imageRef + "|" + imageID + "|running|unhealthy\n"),
		[]byte("core-id|" + imageRef + "|" + imageID + "|exited|unhealthy\n"),
		[]byte(version + "|" + revision + "\n"),
	}}
	runtime := &SplitAgentRuntime{runner: runner}
	ids := map[string]string{"agent": "agent-id", "extension-runner": "extension-id", "core-runner": "core-id"}
	got, err := runtime.inspectAgentContainerIdentities(context.Background(), imageRef, version, revision, ids)
	if err != nil || got != version || runner.calls != len(runner.outputs) {
		t.Fatalf("update admission identity: version=%q calls=%d err=%v", got, runner.calls, err)
	}
}

func TestSplitRuntimeHealthInspectionStillRejectsUnhealthyRunner(t *testing.T) {
	const imageRef = "docker.io/dirextalk/agent:v1.0.72"
	runner := &queuedAgentHostRunner{outputs: [][]byte{
		[]byte("agent-id|" + imageRef + "|sha256:image|running|healthy\n"),
		[]byte("extension-id|" + imageRef + "|sha256:image|running|unhealthy\n"),
	}}
	runtime := &SplitAgentRuntime{runner: runner}
	ids := map[string]string{"agent": "agent-id", "extension-runner": "extension-id", "core-runner": "core-id"}
	if _, err := runtime.inspectAgentContainers(context.Background(), imageRef, "v1.0.72", "90b065df5c042e1f75dd3fab36876e8e47953d00", ids); err == nil {
		t.Fatal("full health inspection accepted an unhealthy runner")
	}
}

func TestSplitAgentUpdatePassesBoundThreeArgumentContract(t *testing.T) {
	runner := &recordingAgentHostRunner{}
	runtime := &SplitAgentRuntime{outputDir: fixedSplitAgentOutputDir, updatePath: fixedSplitAgentUpdatePath, runner: runner, validateExecutable: func(string) error { return nil }}
	release := AgentRelease{Version: "v1.0.1", MinimumServerVersion: "v1.1.1"}
	result, err := runtime.Update(context.Background(), release)
	if err != nil || result != AgentUpdateSucceeded {
		t.Fatalf("Agent update: result=%v err=%v", result, err)
	}
	if runner.name != fixedSplitAgentUpdatePath || !reflect.DeepEqual(runner.args, []string{fixedSplitAgentOutputDir, "v1.0.1", "v1.1.1"}) {
		t.Fatalf("wrapper invocation = %q %q", runner.name, runner.args)
	}
}

func TestSplitAgentUpdateMapsWrapperExitContract(t *testing.T) {
	for _, test := range []struct {
		exitCode int
		want     AgentUpdateResult
		wantErr  bool
	}{{3, AgentUpdateNegative, false}, {1, AgentUpdateFailed, true}, {2, AgentUpdateFailed, true}} {
		t.Run(fmt.Sprintf("exit_%d", test.exitCode), func(t *testing.T) {
			runErr := exec.Command("sh", "-c", fmt.Sprintf("exit %d", test.exitCode)).Run()
			runtime := &SplitAgentRuntime{outputDir: fixedSplitAgentOutputDir, updatePath: fixedSplitAgentUpdatePath, runner: &recordingAgentHostRunner{runErr: runErr}, validateExecutable: func(string) error { return nil }}
			result, err := runtime.Update(context.Background(), AgentRelease{Version: "v1.0.1", MinimumServerVersion: "v1.1.1"})
			if result != test.want || (err != nil) != test.wantErr {
				t.Fatalf("result=%v err=%v", result, err)
			}
		})
	}
}

func TestAgentJobRequiresMinimumAndRevalidatesReceiptServer(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}}
	direct := &directControlRuntime{currentVersion: "v1.2.0"}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime))
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		agentJobRequest("v1.1.0", "", "3e4d8444-2b3d-4f8f-8503-910f58b5b1df"),
		agentJobRequest("v1.1.0", "1.1.5", "3e4d8444-2b3d-4f8f-8503-910f58b5b1df"),
	} {
		if response := postJSON(t, service.Handler(), controlJobsPath, body, testControlToken, ""); response.Code != http.StatusBadRequest {
			t.Fatalf("invalid minimum accepted: %s -> %d %s", body, response.Code, response.Body.String())
		}
	}
	direct.currentVersion = "v1.1.4"
	runtime.status.ServerVersion = "v1.1.4"
	response := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.5", "3e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusConflict || response.Body.String() != "{\"error\":\"agent_requires_newer_server\"}\n" {
		t.Fatalf("receipt-bound server gate not enforced: %d %s", response.Code, response.Body.String())
	}
}

func TestAgentJobAdmissionAllowsUnhealthyReceiptBoundRunners(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{
		status:    AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"},
		statusErr: errors.New("extension-runner is unhealthy"),
	}
	direct := &directControlRuntime{currentVersion: "v1.2.0"}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.5", "6e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusAccepted {
		t.Fatalf("unhealthy source could not enter its recovery update: %d %s", response.Code, response.Body.String())
	}
}

func TestAgentJobAdmissionStillRequiresHealthyReceiptBoundServer(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}}
	direct := &receiptDirectRuntime{current: "v1.2.0", statusErr: errors.New("message-server is unhealthy")}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.5", "9e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusServiceUnavailable || response.Body.String() != "{\"error\":\"runtime_status_unavailable\"}\n" {
		t.Fatalf("unhealthy Message Server passed Agent admission: %d %s", response.Code, response.Body.String())
	}
}

func TestAgentJobAdmissionRejectsDifferentProtectedServerSnapshot(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.1.9"}}
	direct := &directControlRuntime{currentVersion: "v1.2.0"}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.5", "ae4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusServiceUnavailable || response.Body.String() != "{\"error\":\"runtime_status_unavailable\"}\n" {
		t.Fatalf("different protected snapshots passed Agent admission: %d %s", response.Code, response.Body.String())
	}
}

func TestDevelopmentServerReceiptIsValidButCannotSatisfyStableAgentMinimum(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "dev1.2.0"}}
	direct := &directControlRuntime{currentVersion: "dev1.2.0"}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.5", "8e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusConflict || response.Body.String() != "{\"error\":\"agent_requires_newer_server\"}\n" {
		t.Fatalf("development server satisfied a stable Agent minimum: %d %s", response.Code, response.Body.String())
	}
}

func TestAgentJobRevalidatesReceiptAfterHostGate(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}}
	direct := &directControlRuntime{currentVersion: "v1.2.0"}
	gate := NewHostOperationGate()
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime), WithHostOperationGate(gate))
	if err != nil {
		t.Fatal(err)
	}
	repairCtx, releaseRepair := gate.BeginRepair(context.Background())
	request := httptest.NewRequest(http.MethodPost, controlJobsPath, strings.NewReader(agentJobRequest("v1.1.0", "v1.1.5", "5e4d8444-2b3d-4f8f-8503-910f58b5b1df")))
	request.Header.Set(controlTokenHeader, testControlToken)
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		service.Handler().ServeHTTP(response, request)
		close(done)
	}()
	select {
	case <-repairCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("job did not cancel active repair")
	}
	direct.currentVersion = "v1.1.4"
	runtime.mu.Lock()
	runtime.status.ServerVersion = "v1.1.4"
	runtime.mu.Unlock()
	releaseRepair()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("job did not resume after host gate")
	}
	if response.Code != http.StatusConflict || response.Body.String() != "{\"error\":\"agent_requires_newer_server\"}\n" {
		t.Fatalf("post-gate receipt change was not rejected: %d %s", response.Code, response.Body.String())
	}
	state, err := store.Load(context.Background())
	if err != nil || len(state.Jobs) != 0 {
		t.Fatalf("rejected Agent job was persisted: %#v err=%v", state.Jobs, err)
	}
}

func TestCurrentAgentJobQueuesAndExecutesUnifiedImageWrapper(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}, updateResult: AgentUpdateSucceeded}
	direct := &directControlRuntime{currentVersion: "v1.2.0"}
	engine := NewJobEngine(store)
	engine.SetAgentRuntime(runtime)
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime), WithJobEngine(engine))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.5", "4e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	var ticket JobTicket
	decodeResponse(t, response, &ticket)
	if err := engine.RunActive(context.Background()); err != nil {
		t.Fatalf("execute Agent job: %v", err)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job := state.Jobs[ticket.JobID]
	want := AgentRelease{Version: "v1.1.0", MinimumServerVersion: "v1.1.5"}
	if job.Component != ComponentAgent || job.Status != JobSucceeded || job.AgentRelease == nil || len(runtime.updates) != 1 || runtime.updates[0] != want {
		t.Fatalf("Agent job did not close: job=%#v updates=%#v", job, runtime.updates)
	}
}

func TestAgentInfrastructureFailureRetriesThenKeepsRestoredSourceRunning(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}, updateResult: AgentUpdateFailed, updateErr: errors.New("exit status 1")}
	now := time.Now().UTC()
	state := NewRuntimeState()
	job := Job{ID: "job_agent", Component: ComponentAgent, Status: JobQueued, AgentRelease: &AgentRelease{Version: "v1.1.0", MinimumServerVersion: "v1.1.5"}, BearerTokenHashes: []string{tokenHash("bearer")}, IdempotencyKey: "request-agent", CurrentVersion: "v1.0.0", TargetVersion: "v1.1.0", CurrentStep: JobStepValidate, TotalSteps: executionTotalSteps, TotalHops: 1, ServiceAvailable: true, CreatedAt: now, UpdatedAt: now}
	state.Jobs[job.ID], state.Idempotency[job.IdempotencyKey], state.DesiredState = job, job.ID, DesiredUpgrading
	if err := store.Save(context.Background(), state); err != nil {
		t.Fatal(err)
	}
	engine := NewJobEngine(store)
	engine.SetAgentRuntime(runtime)
	if err := engine.RunActive(context.Background()); err == nil {
		t.Fatal("Agent infrastructure failure was hidden")
	}
	loaded, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job = loaded.Jobs[job.ID]
	if job.Status != JobFailed || !job.ServiceAvailable || loaded.DesiredState != DesiredRunning || job.ErrorCode != "agent_update_failed" || len(runtime.updates) != maxUpdateAttempts {
		t.Fatalf("failed Agent update did not retain its restored source after three attempts: job=%#v updates=%d", job, len(runtime.updates))
	}
}

func TestAgentJobRequiresExplicitWrapperSuccessAndTargetInspection(t *testing.T) {
	for _, test := range []struct {
		name              string
		result            AgentUpdateResult
		updateErr         error
		inspectErr        error
		postUpdateVersion string
		wantDesired       DesiredState
		wantCode          string
		wantAvailable     bool
	}{
		{name: "success and target", result: AgentUpdateSucceeded, postUpdateVersion: "v1.1.0", wantDesired: DesiredRunning, wantAvailable: true},
		{name: "exit one despite target", result: AgentUpdateFailed, updateErr: errors.New("exit status 1"), postUpdateVersion: "v1.1.0", wantDesired: DesiredMaintenance, wantCode: "agent_update_failed"},
		{name: "success result with error despite target", result: AgentUpdateSucceeded, updateErr: errors.New("wrapper error"), postUpdateVersion: "v1.1.0", wantDesired: DesiredMaintenance, wantCode: "agent_update_failed"},
		{name: "success with unavailable post inspection", result: AgentUpdateSucceeded, inspectErr: errors.New("inspect failed"), postUpdateVersion: "v1.1.0", wantDesired: DesiredMaintenance, wantCode: "agent_update_failed"},
		{name: "expected negative at original", result: AgentUpdateNegative, postUpdateVersion: "v1.0.0", wantDesired: DesiredRunning, wantCode: "agent_update_rejected", wantAvailable: true},
		{name: "expected negative but target visible", result: AgentUpdateNegative, postUpdateVersion: "v1.1.0", wantDesired: DesiredMaintenance, wantCode: "agent_update_failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
			runtime := &fakeAgentJobRuntime{status: AgentRuntimeStatus{CurrentVersion: "v1.0.0", ServerVersion: "v1.2.0"}, postInspectErr: test.inspectErr, updateResult: test.result, updateErr: test.updateErr, postUpdateVersion: test.postUpdateVersion}
			direct := &directControlRuntime{currentVersion: "v1.2.0"}
			engine := NewJobEngine(store)
			engine.SetAgentRuntime(runtime)
			service, err := NewService(store, testControlToken, WithDirectJobRuntime(direct), WithAgentJobRuntime(runtime), WithJobEngine(engine))
			if err != nil {
				t.Fatal(err)
			}
			response := postJSON(t, service.Handler(), controlJobsPath, agentJobRequest("v1.1.0", "v1.1.5", "4e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
			var ticket JobTicket
			decodeResponse(t, response, &ticket)
			runErr := engine.RunActive(context.Background())
			if test.wantCode == "" && runErr != nil {
				t.Fatalf("successful update failed: %v", runErr)
			}
			if test.wantCode != "" && runErr == nil {
				t.Fatal("non-success wrapper outcome was accepted")
			}
			state, err := store.Load(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			job := state.Jobs[ticket.JobID]
			wantStatus := JobFailed
			if test.wantCode == "" {
				wantStatus = JobSucceeded
			}
			if job.Status != wantStatus || job.ErrorCode != test.wantCode || job.ServiceAvailable != test.wantAvailable || state.DesiredState != test.wantDesired {
				t.Fatalf("job/state = %#v / %q", job, state.DesiredState)
			}
		})
	}
}

func TestExecAgentHostCommandRunnerKillsWrapperProcessGroupOnCancellation(t *testing.T) {
	dir := t.TempDir()
	ready, marker := filepath.Join(dir, "ready"), filepath.Join(dir, "orphan-ran")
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
		t.Fatalf("wrapper child survived cancellation: %v", err)
	}
}
