package updater

import (
	"fmt"
	"net/http"
	"time"
)

// statusRequest preserves the empty direct-status request and the frozen
// release.v1 status fields. Split Agent facts are always read from the
// receipt-bound host runtime; caller versions cannot select infrastructure.
type statusRequest struct {
	CurrentVersion             strictJSONString `json:"current_version"`
	CurrentSchemaVersion       strictJSONInt    `json:"current_schema_version"`
	CurrentSchemaCompatVersion strictJSONInt    `json:"current_schema_compat_version"`
	ClientVersion              strictJSONString `json:"client_version"`
	AgentVersion               strictJSONString `json:"agent_version"`
	AgentMinimumServerVersion  strictJSONString `json:"agent_minimum_server_version"`
}

type ActiveJobStatus struct {
	JobID            string    `json:"job_id"`
	Status           JobStatus `json:"status"`
	CurrentVersion   string    `json:"current_version"`
	TargetVersion    string    `json:"target_version"`
	ServiceAvailable bool      `json:"service_available"`
}

type StatusResponse struct {
	Available             bool               `json:"available"`
	UpdaterReady          bool               `json:"updater_ready"`
	DirectContractVersion int                `json:"direct_contract_version"`
	CurrentVersion        string             `json:"current_version"`
	DesiredState          DesiredState       `json:"desired_state"`
	ActiveJob             *ActiveJobStatus   `json:"active_job,omitempty"`
	Watchdog              WatchdogStatusView `json:"watchdog"`
}

type AgentReleaseStatus struct {
	Available            bool     `json:"available"`
	CurrentVersion       string   `json:"current_version,omitempty"`
	LatestVersion        string   `json:"latest_version,omitempty"`
	MinimumServerVersion string   `json:"minimum_server_version,omitempty"`
	UpdateAvailable      bool     `json:"update_available"`
	Reasons              []string `json:"reasons"`
}

type LegacyStatusOperation struct {
	Kind          string    `json:"kind"`
	PlanToken     string    `json:"plan_token"`
	TargetVersion string    `json:"target_version"`
	ExpiresAt     time.Time `json:"expires_at"`
	Confirm       string    `json:"confirm"`
}

type LegacyStatusResponse struct {
	Available        bool                    `json:"available"`
	ReleaseAvailable bool                    `json:"release_available"`
	UpdateAvailable  bool                    `json:"update_available"`
	DiscoveryStatus  DiscoveryStatus         `json:"discovery_status"`
	CurrentVersion   string                  `json:"current_version"`
	ClientVersion    string                  `json:"client_version"`
	Compatibility    CompatibilityStatus     `json:"compatibility"`
	Reasons          []string                `json:"reasons"`
	Operations       []LegacyStatusOperation `json:"operations"`
	Watchdog         WatchdogStatusView      `json:"watchdog"`
	Agent            AgentReleaseStatus      `json:"agent"`
}

type CompatibilityStatus string

const (
	CompatibilityCompatible CompatibilityStatus = "compatible"
	CompatibilityUnknown    CompatibilityStatus = "unknown"
)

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
	if input.CurrentVersion.Present || input.CurrentSchemaVersion.Present || input.CurrentSchemaCompatVersion.Present || input.ClientVersion.Present || input.AgentVersion.Present || input.AgentMinimumServerVersion.Present {
		if service.agentRuntime == nil {
			writeAPIError(response, http.StatusBadRequest, "invalid_request: unknown status field")
			return
		}
		service.getLegacyAgentStatus(response, request, input)
		return
	}
	if service.directRuntime == nil {
		writeAPIError(response, http.StatusServiceUnavailable, "updater_not_ready")
		return
	}
	currentVersion, err := service.directRuntime.CurrentVersion(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "runtime_status_unavailable")
		return
	}
	if _, err := parseCanonicalVersion("current_version", currentVersion); err != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "runtime_status_unavailable")
		return
	}
	state, err := service.store.Load(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusInternalServerError, "state_read_failed")
		return
	}
	status := StatusResponse{
		Available:             true,
		DirectContractVersion: DirectContractVersion,
		CurrentVersion:        currentVersion,
		DesiredState:          state.DesiredState,
		Watchdog:              publicWatchdogStatus(state.Watchdog),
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
			JobID:            job.ID,
			Status:           job.Status,
			CurrentVersion:   job.CurrentVersion,
			TargetVersion:    job.TargetVersion,
			ServiceAvailable: job.ServiceAvailable,
		}
	}
	status.UpdaterReady = status.ActiveJob == nil && state.DesiredState == DesiredRunning
	writeJSON(response, http.StatusOK, status)
}

func (service *Service) getLegacyAgentStatus(response http.ResponseWriter, request *http.Request, input statusRequest) {
	if !input.CurrentVersion.Present || !input.CurrentSchemaVersion.Present || !input.CurrentSchemaCompatVersion.Present || !input.ClientVersion.Present || !input.AgentVersion.Present || !input.AgentMinimumServerVersion.Present {
		writeAPIError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	if _, err := parseCanonicalVersion("current_version", input.CurrentVersion.Value); err != nil || input.CurrentSchemaVersion.Value < 1 || input.CurrentSchemaCompatVersion.Value < 1 || input.CurrentSchemaCompatVersion.Value > input.CurrentSchemaVersion.Value {
		writeAPIError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	central := AgentRelease{Version: input.AgentVersion.Value, MinimumServerVersion: input.AgentMinimumServerVersion.Value}
	if err := central.Validate(); err != nil {
		writeAPIError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	if service.agentRuntime == nil {
		writeAPIError(response, http.StatusServiceUnavailable, "agent_updater_not_ready")
		return
	}
	agent, err := service.agentRuntime.Inspect(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "agent_runtime_status_unavailable")
		return
	}
	state, err := service.store.Load(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusInternalServerError, "state_read_failed")
		return
	}
	serverVersion, serverErr := parseCanonicalVersion("message-server version", agent.ServerVersion)
	minimumVersion, minimumErr := parseCanonicalVersion("minimum server version", central.MinimumServerVersion)
	currentVersion, currentErr := parseCanonicalVersion("Agent current version", agent.CurrentVersion)
	latestVersion, latestErr := parseCanonicalVersion("Agent latest version", central.Version)
	if serverErr != nil || minimumErr != nil || currentErr != nil || latestErr != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "agent_runtime_status_unavailable")
		return
	}
	reasons := []string{"agent_up_to_date"}
	updateAvailable := currentVersion.LessThan(latestVersion)
	if updateAvailable {
		reasons = []string{"agent_update_available"}
	}
	compatible := !serverVersion.LessThan(minimumVersion)
	status := LegacyStatusResponse{
		Available: true, DiscoveryStatus: DiscoveryFresh, CurrentVersion: agent.ServerVersion,
		ClientVersion: input.ClientVersion.Value, Compatibility: CompatibilityUnknown,
		Reasons: []string{}, Operations: []LegacyStatusOperation{}, Watchdog: publicWatchdogStatus(state.Watchdog),
		Agent: AgentReleaseStatus{Available: true, CurrentVersion: agent.CurrentVersion, LatestVersion: central.Version,
			MinimumServerVersion: central.MinimumServerVersion, UpdateAvailable: updateAvailable && compatible, Reasons: reasons},
	}
	if compatible {
		status.Compatibility = CompatibilityCompatible
	} else {
		status.Agent.Reasons = append(status.Agent.Reasons, "agent_requires_newer_server")
	}
	if updateAvailable && compatible && state.DesiredState == DesiredRunning && !hasActiveJob(state) {
		token, tokenErr := randomToken(32)
		if tokenErr != nil {
			writeAPIError(response, http.StatusInternalServerError, "token_generation_failed")
			return
		}
		plan := AgentPlan{CurrentVersion: agent.CurrentVersion, Release: central, ExpiresAt: service.now().UTC().Add(agentPlanLifetime)}
		if err := service.store.Update(request.Context(), func(state *RuntimeState) error {
			if state.DesiredState != DesiredRunning || hasActiveJob(*state) {
				return fmt.Errorf("status changed")
			}
			referenced := make(map[string]struct{}, len(state.Jobs))
			for _, job := range state.Jobs {
				if job.AgentPlanTokenHash != "" {
					referenced[job.AgentPlanTokenHash] = struct{}{}
				}
			}
			for hash, existing := range state.AgentPlans {
				if !existing.ExpiresAt.After(service.now()) {
					if _, used := referenced[hash]; !used {
						delete(state.AgentPlans, hash)
					}
				}
			}
			for len(state.AgentPlans)-len(referenced) >= maxUnreferencedAgentPlans {
				oldestHash := ""
				var oldest time.Time
				for hash, existing := range state.AgentPlans {
					if _, used := referenced[hash]; used {
						continue
					}
					if oldestHash == "" || existing.ExpiresAt.Before(oldest) {
						oldestHash, oldest = hash, existing.ExpiresAt
					}
				}
				if oldestHash == "" {
					break
				}
				delete(state.AgentPlans, oldestHash)
			}
			state.AgentPlans[tokenHash(token)] = plan
			return nil
		}); err != nil {
			writeAPIError(response, http.StatusConflict, "status_changed")
			return
		}
		status.Operations = append(status.Operations, LegacyStatusOperation{Kind: "agent_upgrade", PlanToken: token, TargetVersion: central.Version, ExpiresAt: plan.ExpiresAt, Confirm: applyConfirmation})
	}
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

func hasActiveJob(state RuntimeState) bool {
	for _, job := range state.Jobs {
		if job.Status.active() {
			return true
		}
	}
	return false
}
