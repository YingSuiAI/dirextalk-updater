package updater

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

type statusRequest struct{}

func (*statusRequest) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return fmt.Errorf("status request must be an empty object")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return err
	}
	if len(fields) != 0 {
		return fmt.Errorf("status request must be an empty object")
	}
	return nil
}

type ActiveJobStatus struct {
	JobID            string           `json:"job_id"`
	Component        ReleaseComponent `json:"component"`
	Status           JobStatus        `json:"status"`
	CurrentVersion   string           `json:"current_version"`
	TargetVersion    string           `json:"target_version"`
	ServiceAvailable bool             `json:"service_available"`
}

type ComponentStatus struct {
	Available      bool     `json:"available"`
	CurrentVersion string   `json:"current_version,omitempty"`
	Reasons        []string `json:"reasons"`
}

type StatusResponse struct {
	Available      bool               `json:"available"`
	UpdaterReady   bool               `json:"updater_ready"`
	CurrentVersion string             `json:"current_version"`
	DesiredState   DesiredState       `json:"desired_state"`
	Agent          ComponentStatus    `json:"agent"`
	ActiveJob      *ActiveJobStatus   `json:"active_job,omitempty"`
	Watchdog       WatchdogStatusView `json:"watchdog"`
}

type WatchdogStatusView struct {
	Status         WatchdogStatus `json:"status"`
	Degraded       bool           `json:"degraded"`
	CooldownUntil  *time.Time     `json:"cooldown_until"`
	LastObservedAt *time.Time     `json:"last_observed_at"`
	ErrorCode      string         `json:"error_code"`
}

func (service *Service) getStatus(response http.ResponseWriter, request *http.Request) {
	if !service.controlAuthorized(request) {
		writeAPIError(response, http.StatusUnauthorized, "control_token_required")
		return
	}
	var input statusRequest
	if err := decodeControlRequest(response, request, &input, "status request"); err != nil {
		writeAPIError(response, http.StatusBadRequest, "invalid_request: "+err.Error())
		return
	}
	if service.directRuntime == nil {
		writeAPIError(response, http.StatusServiceUnavailable, "updater_not_ready")
		return
	}
	serverVersion, err := service.directRuntime.CurrentVersion(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "runtime_status_unavailable")
		return
	}
	if _, err := parseCanonicalServerVersion("server current version", serverVersion); err != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "runtime_status_unavailable")
		return
	}
	state, err := service.store.Load(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusInternalServerError, "state_read_failed")
		return
	}
	status := StatusResponse{
		Available: true, CurrentVersion: serverVersion,
		DesiredState: state.DesiredState,
		Agent:        ComponentStatus{Available: false, Reasons: []string{"agent_release_unavailable"}},
		Watchdog:     publicWatchdogStatus(state.Watchdog),
	}
	if service.agentRuntime != nil {
		status.Agent.Reasons = []string{"agent_receipt_unavailable"}
		if agent, inspectErr := service.agentRuntime.Inspect(request.Context()); inspectErr == nil {
			if _, versionErr := parseCanonicalVersion("Agent current version", agent.CurrentVersion); versionErr == nil && agent.ServerVersion == serverVersion {
				status.Agent = ComponentStatus{Available: true, CurrentVersion: agent.CurrentVersion, Reasons: []string{}}
			} else {
				status.Agent.Reasons = []string{"agent_receipt_invalid"}
			}
		}
	}
	for _, job := range state.Jobs {
		if !job.Status.active() {
			continue
		}
		if status.ActiveJob != nil {
			writeAPIError(response, http.StatusInternalServerError, "state_inconsistent")
			return
		}
		status.ActiveJob = &ActiveJobStatus{
			JobID: job.ID, Component: job.Component, Status: job.Status,
			CurrentVersion: job.CurrentVersion, TargetVersion: job.TargetVersion,
			ServiceAvailable: job.ServiceAvailable,
		}
	}
	status.UpdaterReady = status.ActiveJob == nil && state.DesiredState == DesiredRunning
	writeJSON(response, http.StatusOK, status)
}

func publicWatchdogStatus(state WatchdogState) WatchdogStatusView {
	view := WatchdogStatusView{
		Status:    state.Status,
		Degraded:  state.Status == WatchdogDegraded,
		ErrorCode: state.ErrorCode,
	}
	if !state.CooldownUntil.IsZero() {
		cooldown := state.CooldownUntil.UTC()
		view.CooldownUntil = &cooldown
	}
	if !state.LastObservedAt.IsZero() {
		observed := state.LastObservedAt.UTC()
		view.LastObservedAt = &observed
	}
	return view
}
