package updater

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"testing"
)

type directControlRuntime struct {
	currentVersion string
	currentCalls   int
}

type receiptDirectRuntime struct {
	current           string
	postUpdateVersion string
	result            DirectUpdateResult
	err               error
	statusErr         error
	postInspectErr    error
	targets           []DirectRelease
	results           []DirectUpdateResult
}

func (runtime *receiptDirectRuntime) CurrentVersion(context.Context) (string, error) {
	if len(runtime.targets) > 0 && runtime.postInspectErr != nil {
		return runtime.current, runtime.postInspectErr
	}
	return runtime.current, runtime.statusErr
}

func (runtime *receiptDirectRuntime) UpdateDirect(_ context.Context, release DirectRelease) (DirectUpdateResult, error) {
	runtime.targets = append(runtime.targets, release)
	result := runtime.result
	if len(runtime.results) >= len(runtime.targets) {
		result = runtime.results[len(runtime.targets)-1]
	}
	if result == DirectUpdateSucceeded && runtime.err == nil {
		runtime.current = release.Version
	}
	if runtime.postUpdateVersion != "" {
		runtime.current = runtime.postUpdateVersion
	}
	return result, runtime.err
}

func TestSplitDirectUpdatePassesFixedWrapperContract(t *testing.T) {
	runner := &recordingAgentHostRunner{}
	runtime := &SplitAgentRuntime{
		outputDir: fixedSplitAgentOutputDir, directUpdatePath: fixedSplitDirectUpdatePath,
		runner: runner, validateExecutable: func(name string) error {
			if name != fixedSplitDirectUpdatePath {
				t.Fatalf("validated direct update path = %q", name)
			}
			return nil
		},
	}
	result, err := runtime.UpdateDirect(context.Background(), DirectRelease{Version: "v1.2.4"})
	if err != nil || result != DirectUpdateSucceeded {
		t.Fatalf("direct update failed: result=%v err=%v", result, err)
	}
	if runner.name != fixedSplitDirectUpdatePath || !reflect.DeepEqual(runner.args, []string{fixedSplitAgentOutputDir, "v1.2.4"}) {
		t.Fatalf("wrapper invocation = %q %q", runner.name, runner.args)
	}
}

func TestSplitDirectUpdateMapsWrapperExitContract(t *testing.T) {
	for _, test := range []struct {
		exitCode int
		want     DirectUpdateResult
		wantErr  bool
	}{
		{exitCode: 3, want: DirectUpdateNegative},
		{exitCode: 1, want: DirectUpdateFailed, wantErr: true},
		{exitCode: 2, want: DirectUpdateFailed, wantErr: true},
	} {
		t.Run(fmt.Sprintf("exit_%d", test.exitCode), func(t *testing.T) {
			command := exec.Command("sh", "-c", fmt.Sprintf("exit %d", test.exitCode))
			runErr := command.Run()
			runtime := &SplitAgentRuntime{
				outputDir: fixedSplitAgentOutputDir, directUpdatePath: fixedSplitDirectUpdatePath,
				runner: &recordingAgentHostRunner{runErr: runErr}, validateExecutable: func(string) error { return nil },
			}
			result, err := runtime.UpdateDirect(context.Background(), DirectRelease{Version: "v1.2.4"})
			if result != test.want || (err != nil) != test.wantErr {
				t.Fatalf("result=%v err=%v", result, err)
			}
		})
	}
}

func TestReceiptBoundDirectJobQueuesAndExecutesFixedRuntimeUpdate(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &receiptDirectRuntime{current: "v1.2.3", result: DirectUpdateSucceeded}
	engine := NewJobEngine(store)
	engine.SetDirectRuntime(runtime)
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(runtime), WithJobEngine(engine))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.2.4", "2d4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusAccepted {
		t.Fatalf("queue direct update: %d %s", response.Code, response.Body.String())
	}
	var ticket JobTicket
	decodeResponse(t, response, &ticket)
	if err := engine.RunActive(context.Background()); err != nil {
		t.Fatalf("execute direct update: %v", err)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job := state.Jobs[ticket.JobID]
	if job.Status != JobSucceeded || job.CurrentVersion != "v1.2.4" || state.DesiredState != DesiredRunning {
		t.Fatalf("direct update did not close successfully: %#v", job)
	}
}

func TestReceiptBoundDirectFailureRetriesThenKeepsRestoredSourceRunning(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &receiptDirectRuntime{current: "v1.2.3", result: DirectUpdateFailed, err: errors.New("exit status 1")}
	engine := NewJobEngine(store)
	engine.SetDirectRuntime(runtime)
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(runtime), WithJobEngine(engine))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.2.4", "2d4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	var ticket JobTicket
	decodeResponse(t, response, &ticket)
	if err := engine.RunActive(context.Background()); err == nil {
		t.Fatal("wrapper failure was hidden")
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job := state.Jobs[ticket.JobID]
	if job.Status != JobFailed || !job.ServiceAvailable || job.ErrorCode != "server_update_failed" || state.DesiredState != DesiredRunning || len(runtime.targets) != maxUpdateAttempts {
		t.Fatalf("failed server update did not retain its restored source after three attempts: job=%#v targets=%d", job, len(runtime.targets))
	}
}

func TestReceiptBoundDirectUpdateSucceedsOnThirdAttempt(t *testing.T) {
	store, jobID := seedQueuedDirectExecutionJob(t)
	runtime := &receiptDirectRuntime{
		current: "v1.0.0",
		results: []DirectUpdateResult{DirectUpdateFailed, DirectUpdateFailed, DirectUpdateSucceeded},
	}
	engine := NewJobEngine(store)
	engine.SetDirectRuntime(runtime)
	if err := engine.RunActive(context.Background()); err != nil {
		t.Fatalf("third update attempt failed: %v", err)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job := state.Jobs[jobID]
	if job.Status != JobSucceeded || job.CurrentVersion != "v1.0.3" || !job.ServiceAvailable || state.DesiredState != DesiredRunning || len(runtime.targets) != maxUpdateAttempts {
		t.Fatalf("third attempt did not commit the target: job=%#v targets=%d", job, len(runtime.targets))
	}
}

func TestServerJobRequiresExplicitWrapperSuccessAndTargetInspection(t *testing.T) {
	for _, test := range []struct {
		name              string
		result            DirectUpdateResult
		updateErr         error
		inspectErr        error
		postUpdateVersion string
		wantDesired       DesiredState
		wantCode          string
		wantAvailable     bool
	}{
		{name: "success and target", result: DirectUpdateSucceeded, postUpdateVersion: "v1.2.4", wantDesired: DesiredRunning, wantAvailable: true},
		{name: "exit one despite target", result: DirectUpdateFailed, updateErr: errors.New("exit status 1"), postUpdateVersion: "v1.2.4", wantDesired: DesiredMaintenance, wantCode: "server_update_failed"},
		{name: "success result with error despite target", result: DirectUpdateSucceeded, updateErr: errors.New("wrapper error"), postUpdateVersion: "v1.2.4", wantDesired: DesiredMaintenance, wantCode: "server_update_failed"},
		{name: "success with unavailable post inspection", result: DirectUpdateSucceeded, inspectErr: errors.New("inspect failed"), postUpdateVersion: "v1.2.4", wantDesired: DesiredMaintenance, wantCode: "server_update_failed"},
		{name: "expected negative at original", result: DirectUpdateNegative, postUpdateVersion: "v1.2.3", wantDesired: DesiredRunning, wantCode: "server_update_rejected", wantAvailable: true},
		{name: "expected negative but target visible", result: DirectUpdateNegative, postUpdateVersion: "v1.2.4", wantDesired: DesiredMaintenance, wantCode: "server_update_failed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
			runtime := &receiptDirectRuntime{current: "v1.2.3", result: test.result, err: test.updateErr, postInspectErr: test.inspectErr, postUpdateVersion: test.postUpdateVersion}
			engine := NewJobEngine(store)
			engine.SetDirectRuntime(runtime)
			service, err := NewService(store, testControlToken, WithDirectJobRuntime(runtime), WithJobEngine(engine))
			if err != nil {
				t.Fatal(err)
			}
			response := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.2.4", "2d4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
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

func TestReceiptBoundDirectNegativeWithUnverifiedRuntimeEntersMaintenance(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &receiptDirectRuntime{current: "v1.2.3", result: DirectUpdateNegative}
	engine := NewJobEngine(store)
	engine.SetDirectRuntime(runtime)
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(runtime), WithJobEngine(engine))
	if err != nil {
		t.Fatal(err)
	}
	response := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.2.4", "2d4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	var ticket JobTicket
	decodeResponse(t, response, &ticket)
	runtime.statusErr = errors.New("receipt unavailable")
	if err := engine.RunActive(context.Background()); err == nil {
		t.Fatal("unverified negative result was hidden")
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	job := state.Jobs[ticket.JobID]
	if job.Status != JobFailed || job.ServiceAvailable || job.ErrorCode != "server_update_failed" || state.DesiredState != DesiredMaintenance {
		t.Fatalf("unverified negative result did not fail closed: %#v / %q", job, state.DesiredState)
	}
}

func TestReceiptBoundDirectJobResumesSameWrapperTargetAfterProcessRestart(t *testing.T) {
	store, jobID := seedQueuedDirectExecutionJob(t)
	target := *mustLoadJob(t, store, jobID).DirectRelease
	runtime := &receiptDirectRuntime{
		current: "v1.0.0", results: []DirectUpdateResult{DirectUpdateSucceeded, DirectUpdateSucceeded},
	}
	if err := store.Update(context.Background(), func(state *RuntimeState) error {
		job := state.Jobs[jobID]
		job.Status = JobPulling
		job.CurrentStep = JobStepPulling
		job.CompletedSteps = 1
		state.Jobs[jobID] = job
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if result, err := runtime.UpdateDirect(context.Background(), target); err != nil || result != DirectUpdateSucceeded {
		t.Fatalf("first wrapper mutation: result=%v err=%v", result, err)
	}
	engine := NewJobEngine(store)
	engine.SetDirectRuntime(runtime)
	if err := engine.RunActive(context.Background()); err != nil {
		t.Fatalf("resume direct update: %v", err)
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if job := state.Jobs[jobID]; job.Status != JobSucceeded || job.CurrentVersion != target.Version {
		t.Fatalf("resumed wrapper did not converge: %#v", job)
	}
	if len(runtime.targets) != 2 || runtime.targets[0] != target || runtime.targets[1] != target {
		t.Fatalf("restart did not invoke the same wrapper target twice: %#v", runtime.targets)
	}
}

func mustLoadJob(t *testing.T, store *StateStore, jobID string) Job {
	t.Helper()
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return state.Jobs[jobID]
}

func (runtime *directControlRuntime) CurrentVersion(context.Context) (string, error) {
	runtime.currentCalls++
	return runtime.currentVersion, nil
}

func TestControlDirectJobQueuesAnyNewerCentralTargetWithoutReleaseLookup(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	runtime := &directControlRuntime{currentVersion: "v1.0.5"}
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(runtime))
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	response := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.7", "2d4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusAccepted {
		t.Fatalf("create direct job: %d %s", response.Code, response.Body.String())
	}
	state, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(store.Path())
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range [][]byte{[]byte(`"image_digest"`), []byte(`"release_chain"`), []byte(`"release_index_digest"`), []byte(`"client_version"`)} {
		if bytes.Contains(data, forbidden) {
			t.Fatalf("new direct job persisted forbidden infrastructure metadata %s: %s", forbidden, data)
		}
	}
	if runtime.currentCalls != 1 || len(state.Jobs) != 1 {
		t.Fatalf("direct target was not queued without release discovery: current_calls=%d state=%#v", runtime.currentCalls, state)
	}
	for _, job := range state.Jobs {
		if job.Component != ComponentServer || job.DirectRelease == nil || job.DirectRelease.Version != "v1.0.7" || job.CurrentVersion != "v1.0.5" || job.TargetVersion != "v1.0.7" {
			t.Fatalf("job persisted more than the centrally authorized target version: %#v", job)
		}
	}
}

func TestControlDirectJobDoesNotRequireClientReleaseMetadata(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(&directControlRuntime{currentVersion: "v1.0.5"}))
	if err != nil {
		t.Fatal(err)
	}
	body := directJobRequest("v1.0.7", "3d4d8444-2b3d-4f8f-8503-910f58b5b1df")
	response := postJSON(t, service.Handler(), controlJobsPath, body, testControlToken, "")
	if response.Code != http.StatusAccepted {
		t.Fatalf("metadata-free direct request was rejected: %d %s", response.Code, response.Body.String())
	}
}

func TestControlServerJobAcceptsSameChannelDevelopmentVersion(t *testing.T) {
	store := NewStateStore(filepath.Join(t.TempDir(), "state.json"))
	service, err := NewService(store, testControlToken, WithDirectJobRuntime(&directControlRuntime{currentVersion: "dev1.0.3"}))
	if err != nil {
		t.Fatal(err)
	}
	crossChannel := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("v1.0.4", "7e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if crossChannel.Code != http.StatusConflict {
		t.Fatalf("cross-channel target accepted: %d %s", crossChannel.Code, crossChannel.Body.String())
	}
	response := postJSON(t, service.Handler(), controlJobsPath, directJobRequest("dev1.0.4", "6e4d8444-2b3d-4f8f-8503-910f58b5b1df"), testControlToken, "")
	if response.Code != http.StatusAccepted {
		t.Fatalf("same-channel development target rejected: %d %s", response.Code, response.Body.String())
	}
}
