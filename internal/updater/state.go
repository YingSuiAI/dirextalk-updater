package updater

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const RuntimeStateSchemaVersion = 8

type DesiredState string

const (
	DesiredRunning       DesiredState = "running"
	DesiredUpgrading     DesiredState = "upgrading"
	DesiredMaintenance   DesiredState = "maintenance"
	DesiredDeprovisioned DesiredState = "deprovisioned"
)

func (state DesiredState) valid() bool {
	switch state {
	case DesiredRunning, DesiredUpgrading, DesiredMaintenance, DesiredDeprovisioned:
		return true
	default:
		return false
	}
}

type JobStatus string

const (
	JobQueued     JobStatus = "queued"
	JobPulling    JobStatus = "pulling"
	JobSucceeded  JobStatus = "succeeded"
	JobFailed     JobStatus = "failed"
	JobRolledBack JobStatus = "rolled_back"
)

type ReleaseComponent string

const (
	ComponentServer ReleaseComponent = "server"
	ComponentAgent  ReleaseComponent = "agent"
)

func (component ReleaseComponent) valid() bool {
	return component == ComponentServer || component == ComponentAgent
}

type Job struct {
	ID                string           `json:"id"`
	Component         ReleaseComponent `json:"component"`
	Status            JobStatus        `json:"status"`
	DirectRelease     *DirectRelease   `json:"direct_release,omitempty"`
	AgentRelease      *AgentRelease    `json:"agent_release,omitempty"`
	BearerTokenHashes []string         `json:"bearer_token_hashes"`
	IdempotencyKey    string           `json:"idempotency_key"`
	CurrentVersion    string           `json:"current_version,omitempty"`
	TargetVersion     string           `json:"target_version"`
	CurrentStep       JobStep          `json:"current_step,omitempty"`
	CompletedSteps    int              `json:"completed_steps,omitempty"`
	TotalSteps        int              `json:"total_steps,omitempty"`
	CurrentHop        int              `json:"current_hop,omitempty"`
	TotalHops         int              `json:"total_hops,omitempty"`
	ServiceAvailable  bool             `json:"service_available"`
	LastSafeVersion   string           `json:"last_safe_version,omitempty"`
	ErrorCode         string           `json:"error_code,omitempty"`
	ErrorMessage      string           `json:"error_message,omitempty"`
	CreatedAt         time.Time        `json:"created_at"`
	UpdatedAt         time.Time        `json:"updated_at"`
}

type WatchdogStatus string

const (
	WatchdogUnknown    WatchdogStatus = "unknown"
	WatchdogHealthy    WatchdogStatus = "healthy"
	WatchdogObserving  WatchdogStatus = "observing"
	WatchdogRepairing  WatchdogStatus = "repairing"
	WatchdogDegraded   WatchdogStatus = "degraded"
	WatchdogSuppressed WatchdogStatus = "suppressed"
)

func (status WatchdogStatus) valid() bool {
	switch status {
	case WatchdogUnknown, WatchdogHealthy, WatchdogObserving, WatchdogRepairing, WatchdogDegraded, WatchdogSuppressed:
		return true
	default:
		return false
	}
}

type WatchdogState struct {
	Status              WatchdogStatus `json:"status"`
	ConsecutiveFailures int            `json:"consecutive_failures,omitempty"`
	Attempts            []time.Time    `json:"attempts,omitempty"`
	CooldownUntil       time.Time      `json:"cooldown_until,omitempty"`
	LastObservedAt      time.Time      `json:"last_observed_at,omitempty"`
	LastRepairAt        time.Time      `json:"last_repair_at,omitempty"`
	ErrorCode           string         `json:"error_code,omitempty"`
}

type RuntimeState struct {
	SchemaVersion int               `json:"schema_version"`
	DesiredState  DesiredState      `json:"desired_state"`
	Watchdog      WatchdogState     `json:"watchdog"`
	Jobs          map[string]Job    `json:"jobs,omitempty"`
	Idempotency   map[string]string `json:"idempotency,omitempty"`
}

func NewRuntimeState() RuntimeState {
	return RuntimeState{
		SchemaVersion: RuntimeStateSchemaVersion,
		DesiredState:  DesiredRunning,
		Watchdog:      WatchdogState{Status: WatchdogUnknown},
		Jobs:          map[string]Job{},
		Idempotency:   map[string]string{},
	}
}

func (state *RuntimeState) normalizeAndValidate() error {
	if state.SchemaVersion != RuntimeStateSchemaVersion {
		return fmt.Errorf("state schema_version %d is not supported", state.SchemaVersion)
	}
	if !state.DesiredState.valid() {
		return fmt.Errorf("desired_state %q is invalid", state.DesiredState)
	}
	if !state.Watchdog.Status.valid() {
		return fmt.Errorf("watchdog status %q is invalid", state.Watchdog.Status)
	}
	if state.Watchdog.ConsecutiveFailures < 0 || state.Watchdog.ConsecutiveFailures > watchdogObservationThreshold {
		return fmt.Errorf("watchdog consecutive_failures is invalid")
	}
	if len(state.Watchdog.Attempts) > watchdogMaxAttempts {
		return fmt.Errorf("watchdog attempts exceed the fixed budget")
	}
	for index, attempt := range state.Watchdog.Attempts {
		if attempt.IsZero() || (index > 0 && attempt.Before(state.Watchdog.Attempts[index-1])) {
			return fmt.Errorf("watchdog attempts are invalid")
		}
	}
	switch state.Watchdog.ErrorCode {
	case "", "observation_failed", "repair_failed":
	default:
		return fmt.Errorf("watchdog error_code is invalid")
	}
	if state.Watchdog.Status == WatchdogDegraded && state.Watchdog.CooldownUntil.IsZero() {
		return fmt.Errorf("degraded watchdog requires cooldown_until")
	}
	if state.Jobs == nil {
		state.Jobs = map[string]Job{}
	}
	if state.Idempotency == nil {
		state.Idempotency = map[string]string{}
	}
	for jobID, job := range state.Jobs {
		if job.ID == "" || job.ID != jobID {
			return fmt.Errorf("job id is invalid")
		}
		if !job.Status.valid() {
			return fmt.Errorf("job %s status %q is invalid", jobID, job.Status)
		}
		if job.AgentRelease != nil {
			if job.Component != ComponentAgent || job.DirectRelease != nil {
				return fmt.Errorf("job %s Agent release boundary is invalid", jobID)
			}
			if err := job.AgentRelease.Validate(); err != nil {
				return fmt.Errorf("job %s Agent release is invalid: %w", jobID, err)
			}
			if job.TargetVersion != job.AgentRelease.Version || job.TotalHops != 1 || job.CurrentHop < 0 || job.CurrentHop > 1 {
				return fmt.Errorf("job %s Agent release progress is invalid", jobID)
			}
			current, currentErr := parseCanonicalVersion("current_version", job.CurrentVersion)
			target, targetErr := parseCanonicalVersion("target_version", job.TargetVersion)
			if currentErr != nil || targetErr != nil || current.GreaterThan(target) {
				return fmt.Errorf("job %s Agent release versions are invalid", jobID)
			}
		} else if job.DirectRelease != nil {
			if job.Component != ComponentServer {
				return fmt.Errorf("job %s server release boundary is invalid", jobID)
			}
			if err := job.DirectRelease.Validate(); err != nil {
				return fmt.Errorf("job %s direct release is invalid: %w", jobID, err)
			}
			if job.TargetVersion != job.DirectRelease.Version || job.TotalHops != 1 || job.CurrentHop < 0 || job.CurrentHop > 1 {
				return fmt.Errorf("job %s direct release progress is invalid", jobID)
			}
			current, currentErr := parseCanonicalServerVersion("current_version", job.CurrentVersion)
			target, targetErr := parseCanonicalServerVersion("target_version", job.TargetVersion)
			if currentErr != nil || targetErr != nil || strings.HasPrefix(job.CurrentVersion, "dev") != strings.HasPrefix(job.TargetVersion, "dev") || current.GreaterThan(target) {
				return fmt.Errorf("job %s direct release versions are invalid", jobID)
			}
		} else {
			return fmt.Errorf("job %s release component is missing", jobID)
		}
		if job.IdempotencyKey == "" || state.Idempotency[job.IdempotencyKey] != jobID {
			return fmt.Errorf("job %s idempotency mapping is invalid", jobID)
		}
		if len(job.BearerTokenHashes) == 0 {
			return fmt.Errorf("job %s has no bearer token hash", jobID)
		}
		for _, bearerHash := range job.BearerTokenHashes {
			if !storedTokenHashValid(bearerHash) {
				return fmt.Errorf("job %s bearer token hash is invalid", jobID)
			}
		}
		if err := job.validateExecutionState(); err != nil {
			return fmt.Errorf("job %s execution state is invalid: %w", jobID, err)
		}
	}
	for idempotencyKey, jobID := range state.Idempotency {
		job, ok := state.Jobs[jobID]
		if idempotencyKey == "" || !ok || job.IdempotencyKey != idempotencyKey {
			return fmt.Errorf("idempotency mapping is invalid")
		}
	}
	activeJobs := countActiveJobs(*state)
	if activeJobs > 1 {
		return fmt.Errorf("more than one active job is not allowed")
	}
	activeJob := activeJobs == 1
	if state.DesiredState == DesiredUpgrading && !activeJob {
		return fmt.Errorf("desired_state upgrading requires an active job")
	}
	if activeJob && state.DesiredState != DesiredUpgrading {
		return fmt.Errorf("an active job requires desired_state upgrading")
	}
	return nil
}

func storedTokenHashValid(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size && value == strings.ToLower(value)
}

type StateStore struct {
	path          string
	syncDirectory func(string) error
	mu            sync.Mutex
}

func NewStateStore(path string) *StateStore {
	return &StateStore{path: path, syncDirectory: syncDirectory}
}

func (store *StateStore) Path() string {
	return store.path
}

func (store *StateStore) Load(ctx context.Context) (RuntimeState, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.loadLocked(ctx)
}

func (store *StateStore) loadLocked(ctx context.Context) (RuntimeState, error) {
	if err := ctx.Err(); err != nil {
		return RuntimeState{}, err
	}
	data, err := os.ReadFile(store.path)
	if errors.Is(err, os.ErrNotExist) {
		return NewRuntimeState(), nil
	}
	if err != nil {
		return RuntimeState{}, fmt.Errorf("read updater state: %w", err)
	}
	var state RuntimeState
	if err := decodeStrict(data, &state, "updater state"); err != nil {
		return RuntimeState{}, err
	}
	if err := state.normalizeAndValidate(); err != nil {
		return RuntimeState{}, err
	}
	return state, nil
}

func (store *StateStore) Save(ctx context.Context, state RuntimeState) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.saveLocked(ctx, state)
}

// Update serializes a complete read-modify-write transaction. Callers must not
// perform external I/O in mutate because the state lock remains held until the
// updated snapshot has been durably committed or the write has failed.
func (store *StateStore) Update(ctx context.Context, mutate func(*RuntimeState) error) error {
	if mutate == nil {
		return fmt.Errorf("state mutation is required")
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	state, err := store.loadLocked(ctx)
	if err != nil {
		return err
	}
	if err := mutate(&state); err != nil {
		return err
	}
	return store.saveLocked(ctx, state)
}

func (store *StateStore) saveLocked(ctx context.Context, state RuntimeState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := state.normalizeAndValidate(); err != nil {
		return err
	}
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(state); err != nil {
		return fmt.Errorf("encode updater state: %w", err)
	}
	directory := filepath.Dir(store.path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create updater state directory: %w", err)
	}
	if err := os.Chmod(directory, 0o700); err != nil {
		return fmt.Errorf("protect updater state directory: %w", err)
	}
	temporary, err := os.CreateTemp(directory, "."+filepath.Base(store.path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create updater state temp file: %w", err)
	}
	temporaryPath := temporary.Name()
	keepTemporary := false
	defer func() {
		if !keepTemporary {
			_ = os.Remove(temporaryPath)
		}
	}()
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("protect updater state temp file: %w", err)
	}
	if _, err := temporary.Write(buffer.Bytes()); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("write updater state temp file: %w", err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("fsync updater state temp file: %w", err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("close updater state temp file: %w", err)
	}
	if err := os.Rename(temporaryPath, store.path); err != nil {
		return fmt.Errorf("replace updater state: %w", err)
	}
	keepTemporary = true
	if err := store.syncDirectory(directory); err != nil {
		return fmt.Errorf("fsync updater state directory: %w", err)
	}
	return nil
}
