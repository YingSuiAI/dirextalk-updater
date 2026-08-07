package updater

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const executionTotalSteps = 2

type JobStep string

const (
	JobStepValidate JobStep = "validating"
	JobStepPulling  JobStep = "pulling"
	JobStepComplete JobStep = "complete"
)

var upgradePhaseRanks = map[JobStatus]int{
	JobPulling: 2,
}

func (status JobStatus) valid() bool {
	if _, ok := upgradePhaseRanks[status]; ok {
		return true
	}
	switch status {
	case JobQueued, JobSucceeded, JobFailed, JobRolledBack:
		return true
	default:
		return false
	}
}

func (status JobStatus) active() bool {
	_, upgrade := upgradePhaseRanks[status]
	return upgrade || status == JobQueued
}

func (job Job) validateExecutionState() error {
	if job.TotalSteps != executionTotalSteps || job.CompletedSteps < 0 || job.CompletedSteps > job.TotalSteps || job.TotalHops != 1 || job.CurrentHop < 0 || job.CurrentHop > 1 {
		return fmt.Errorf("progress is invalid")
	}
	if job.Status.active() && (job.CurrentHop != 0 || job.CurrentStep == "") {
		return fmt.Errorf("active job progress is invalid")
	}
	if job.Status == JobQueued && job.CurrentStep != JobStepValidate {
		return fmt.Errorf("queued job must start at validation")
	}
	if job.Status == JobSucceeded || job.Status == JobFailed || job.Status == JobRolledBack {
		if job.CurrentStep != JobStepComplete {
			return fmt.Errorf("terminal job must be complete")
		}
	}
	if job.Status == JobSucceeded && (!job.ServiceAvailable || job.ErrorCode != "" || job.ErrorMessage != "" || job.CurrentHop != 1 || job.CompletedSteps != job.TotalSteps || job.CurrentVersion != job.TargetVersion) {
		return fmt.Errorf("succeeded job is inconsistent")
	}
	if job.Status == JobFailed && job.ErrorCode == "" {
		return fmt.Errorf("failed job requires error_code")
	}
	return nil
}

type JobEngine struct {
	store         *StateStore
	agentRuntime  AgentJobRuntime
	directRuntime DirectUpdateJobRuntime
	now           func() time.Time
}

func (engine *JobEngine) SetAgentRuntime(runtime AgentJobRuntime) { engine.agentRuntime = runtime }
func (engine *JobEngine) SetDirectRuntime(runtime DirectUpdateJobRuntime) {
	engine.directRuntime = runtime
}

func NewJobEngine(store *StateStore) *JobEngine {
	return &JobEngine{store: store, now: time.Now}
}

func (engine *JobEngine) RunActive(ctx context.Context) error {
	if engine == nil || engine.store == nil || (engine.agentRuntime == nil && engine.directRuntime == nil) {
		return fmt.Errorf("job engine is not configured")
	}
	job, found, err := engine.activeJob(ctx)
	if err != nil || !found {
		return err
	}
	switch job.Component {
	case ComponentAgent:
		return engine.runAgentActive(ctx, job)
	case ComponentServer:
		return engine.runServerActive(ctx, job)
	default:
		return fmt.Errorf("active job %s has invalid component %q", job.ID, job.Component)
	}
}

func (engine *JobEngine) runAgentActive(ctx context.Context, job Job) error {
	if engine.agentRuntime == nil || job.AgentRelease == nil {
		return fmt.Errorf("job engine Agent runtime is not configured")
	}
	return engine.runCurrentRelease(ctx, job, func(ctx context.Context) (bool, error) {
		result, err := engine.agentRuntime.Update(ctx, *job.AgentRelease)
		return result == AgentUpdateNegative, err
	}, func(ctx context.Context) (string, error) {
		status, err := engine.agentRuntime.Inspect(ctx)
		return status.CurrentVersion, err
	}, "agent")
}

func (engine *JobEngine) runServerActive(ctx context.Context, job Job) error {
	if engine.directRuntime == nil || job.DirectRelease == nil {
		return fmt.Errorf("job engine server runtime is not configured")
	}
	return engine.runCurrentRelease(ctx, job, func(ctx context.Context) (bool, error) {
		result, err := engine.directRuntime.UpdateDirect(ctx, *job.DirectRelease)
		return result == DirectUpdateNegative, err
	}, engine.directRuntime.CurrentVersion, "server")
}

func (engine *JobEngine) runCurrentRelease(ctx context.Context, job Job, update func(context.Context) (bool, error), inspect func(context.Context) (string, error), component string) error {
	if job.Status != JobQueued && job.Status != JobPulling {
		return fmt.Errorf("active %s job %s has unsupported status %q", component, job.ID, job.Status)
	}
	if err := engine.updateJob(ctx, job.ID, func(job *Job, _ *RuntimeState) {
		job.Status, job.CurrentStep, job.CompletedSteps, job.ServiceAvailable = JobPulling, JobStepPulling, 1, true
	}); err != nil {
		return err
	}
	negative, updateErr := update(ctx)
	observed, inspectErr := inspect(ctx)
	if inspectErr == nil && observed == job.TargetVersion {
		return engine.updateJob(ctx, job.ID, func(job *Job, state *RuntimeState) {
			job.Status, job.CurrentStep = JobSucceeded, JobStepComplete
			job.CurrentVersion, job.LastSafeVersion = job.TargetVersion, job.TargetVersion
			job.CurrentHop, job.CompletedSteps, job.ServiceAvailable = 1, executionTotalSteps, true
			job.ErrorCode, job.ErrorMessage = "", ""
			state.DesiredState = DesiredRunning
		})
	}
	if negative && inspectErr == nil && observed == job.CurrentVersion {
		persistErr := engine.finishFailed(ctx, job.ID, component+"_update_rejected", "The release change was rejected before a new version was activated.", true, DesiredRunning)
		return errors.Join(fmt.Errorf("%s update rejected", component), persistErr)
	}
	if updateErr == nil {
		updateErr = fmt.Errorf("adapter result did not match the observed runtime")
	}
	if inspectErr == nil && observed == job.CurrentVersion {
		status := JobFailed
		if component == "agent" {
			status = JobRolledBack
		}
		persistErr := engine.updateJob(ctx, job.ID, func(stored *Job, state *RuntimeState) {
			stored.Status, stored.CurrentStep, stored.CompletedSteps = status, JobStepComplete, 0
			stored.ServiceAvailable = true
			stored.ErrorCode = component + "_update_failed"
			stored.ErrorMessage = "The update failed and the prior receipt-bound runtime remains available."
			state.DesiredState = DesiredRunning
		})
		return errors.Join(fmt.Errorf("%s update failed while prior runtime remains available: %w", component, updateErr), persistErr)
	}
	persistErr := engine.finishFailed(ctx, job.ID, component+"_recovery_unverified", "The update failed and the receipt-bound runtime could not be verified.", false, DesiredMaintenance)
	return errors.Join(fmt.Errorf("%s update runtime is unverified: %w", component, updateErr), inspectErr, persistErr)
}

func (engine *JobEngine) finishFailed(ctx context.Context, jobID, code, message string, available bool, desired DesiredState) error {
	return engine.updateJob(ctx, jobID, func(job *Job, state *RuntimeState) {
		job.Status, job.CurrentStep = JobFailed, JobStepComplete
		job.ServiceAvailable, job.ErrorCode, job.ErrorMessage = available, code, message
		state.DesiredState = desired
	})
}

func (engine *JobEngine) activeJob(ctx context.Context) (Job, bool, error) {
	state, err := engine.store.Load(ctx)
	if err != nil {
		return Job{}, false, err
	}
	var active *Job
	for _, candidate := range state.Jobs {
		if !candidate.Status.active() {
			continue
		}
		if active != nil {
			return Job{}, false, fmt.Errorf("more than one active job")
		}
		copy := candidate
		active = &copy
	}
	if active == nil {
		return Job{}, false, nil
	}
	return *active, true, nil
}

func (engine *JobEngine) updateJob(ctx context.Context, jobID string, mutate func(*Job, *RuntimeState)) error {
	return engine.store.Update(ctx, func(state *RuntimeState) error {
		job, ok := state.Jobs[jobID]
		if !ok {
			return fmt.Errorf("job %s no longer exists", jobID)
		}
		mutate(&job, state)
		job.UpdatedAt = engine.now().UTC()
		state.Jobs[jobID] = job
		return nil
	})
}

func countActiveJobs(state RuntimeState) int {
	count := 0
	for _, job := range state.Jobs {
		if job.Status.active() {
			count++
		}
	}
	return count
}

func hasActiveJob(state RuntimeState) bool { return countActiveJobs(state) != 0 }
