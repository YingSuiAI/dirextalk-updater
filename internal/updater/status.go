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

type StatusResponse struct {
	Available    bool               `json:"available"`
	UpdaterReady bool               `json:"updater_ready"`
	DesiredState DesiredState       `json:"desired_state"`
	ActiveJob    *ActiveJobStatus   `json:"active_job,omitempty"`
	Watchdog     WatchdogStatusView `json:"watchdog"`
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
	state, err := service.store.Load(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusInternalServerError, "state_read_failed")
		return
	}
	status := StatusResponse{
		Available:    true,
		DesiredState: state.DesiredState,
		Watchdog:     publicWatchdogStatus(state.Watchdog),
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
