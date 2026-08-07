package updater

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
)

const (
	apiPrefix               = "/_dirextalk/updater/v1/"
	controlJobsPath         = apiPrefix + "control/jobs"
	controlStatusPath       = apiPrefix + "control/status"
	controlDesiredStatePath = apiPrefix + "control/desired-state"
	publicJobsPrefix        = apiPrefix + "jobs/"
	controlTokenHeader      = "X-Dirextalk-Control-Token"
	applyConfirmation       = "apply_release_change"
	maxRequestBytes         = 64 * 1024
)

var canonicalUUIDPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

type Service struct {
	store            *StateStore
	controlTokenHash string
	now              func() time.Time
	directRuntime    DirectJobRuntime
	agentRuntime     AgentJobRuntime
	jobEngine        *JobEngine
	jobSignal        chan struct{}
	logf             func(string, ...any)
	hostGate         *HostOperationGate
}

type ServiceOption func(*Service)

// WithDirectJobRuntime connects host-owned current-version inspection to the
// control plane. The authenticated caller supplies the centrally authorized
// target version.
func WithDirectJobRuntime(runtime DirectJobRuntime) ServiceOption {
	return func(service *Service) {
		service.directRuntime = runtime
	}
}

func WithAgentJobRuntime(runtime AgentJobRuntime) ServiceOption {
	return func(service *Service) {
		service.agentRuntime = runtime
	}
}

func WithJobEngine(engine *JobEngine) ServiceOption {
	return func(service *Service) {
		service.jobEngine = engine
	}
}

func WithLogger(logf func(string, ...any)) ServiceOption {
	return func(service *Service) {
		service.logf = logf
	}
}

func WithHostOperationGate(gate *HostOperationGate) ServiceOption {
	return func(service *Service) {
		if gate != nil {
			service.hostGate = gate
		}
	}
}

func NewService(store *StateStore, controlToken string, options ...ServiceOption) (*Service, error) {
	if store == nil {
		return nil, fmt.Errorf("state store is required")
	}
	if strings.TrimSpace(controlToken) == "" {
		return nil, fmt.Errorf("control token is required")
	}
	if _, err := store.Load(context.Background()); err != nil {
		return nil, err
	}
	service := &Service{
		store:            store,
		controlTokenHash: tokenHash(controlToken),
		now:              time.Now,
		jobSignal:        make(chan struct{}, 1),
		logf:             log.Printf,
		hostGate:         NewHostOperationGate(),
	}
	for _, option := range options {
		option(service)
	}
	if service.jobEngine != nil && service.jobEngine.store != store {
		return nil, fmt.Errorf("job engine must use the service state store")
	}
	if service.logf == nil {
		return nil, fmt.Errorf("service logger is required")
	}
	return service, nil
}

func (service *Service) RunJobs(ctx context.Context) {
	if service == nil || service.jobEngine == nil {
		return
	}
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		if err := service.jobEngine.RunActive(ctx); err != nil && ctx.Err() == nil {
			service.logf("dirextalk updater job execution attempt failed: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-service.jobSignal:
		case <-ticker.C:
		}
	}
}

func (service *Service) wakeJobRunner() {
	if service.jobEngine == nil {
		return
	}
	select {
	case service.jobSignal <- struct{}{}:
	default:
	}
}

func (service *Service) Handler() http.Handler {
	return http.HandlerFunc(service.serveHTTP)
}

func (service *Service) serveHTTP(response http.ResponseWriter, request *http.Request) {
	switch {
	case request.URL.Path == controlJobsPath:
		if request.Method != http.MethodPost {
			writeAPIError(response, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		service.createJob(response, request)
	case request.URL.Path == controlStatusPath:
		if request.Method != http.MethodPost {
			writeAPIError(response, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		service.getStatus(response, request)
	case request.URL.Path == controlDesiredStatePath:
		if request.Method != http.MethodPost {
			writeAPIError(response, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		service.setDesiredState(response, request)
	case strings.HasPrefix(request.URL.Path, publicJobsPrefix):
		service.servePublicJob(response, request)
	default:
		writeAPIError(response, http.StatusNotFound, "not_found")
	}
}

type createJobWireRequest struct {
	Component            strictJSONString `json:"component"`
	TargetVersion        strictJSONString `json:"target_version"`
	MinimumServerVersion strictJSONString `json:"minimum_server_version"`
	IdempotencyKey       strictJSONString `json:"idempotency_key"`
	Confirm              strictJSONString `json:"confirm"`
}

type JobTicket struct {
	JobID     string    `json:"job_id"`
	JobToken  string    `json:"job_token"`
	StatusURL string    `json:"status_url"`
	Status    JobStatus `json:"status"`
}

type publicJob struct {
	JobID            string           `json:"job_id"`
	Component        ReleaseComponent `json:"component"`
	Status           JobStatus        `json:"status"`
	CurrentVersion   string           `json:"current_version,omitempty"`
	TargetVersion    string           `json:"target_version"`
	CurrentStep      JobStep          `json:"current_step,omitempty"`
	CompletedSteps   int              `json:"completed_steps"`
	TotalSteps       int              `json:"total_steps"`
	CompletedHops    int              `json:"completed_hops"`
	TotalHops        int              `json:"total_hops"`
	ServiceAvailable bool             `json:"service_available"`
	LastSafeVersion  string           `json:"last_safe_version,omitempty"`
	ErrorCode        string           `json:"error_code,omitempty"`
	ErrorMessage     string           `json:"error_message,omitempty"`
	CreatedAt        time.Time        `json:"created_at"`
	UpdatedAt        time.Time        `json:"updated_at"`
}

func (service *Service) createJob(response http.ResponseWriter, request *http.Request) {
	if !service.controlAuthorized(request) {
		writeAPIError(response, http.StatusUnauthorized, "control_token_required")
		return
	}
	var input createJobWireRequest
	if err := decodeControlRequest(response, request, &input, "job request"); err != nil {
		writeAPIError(response, http.StatusBadRequest, "invalid_request: "+err.Error())
		return
	}
	component := ReleaseComponent(strings.TrimSpace(input.Component.Value))
	targetVersion := strings.TrimSpace(input.TargetVersion.Value)
	minimumServerVersion := strings.TrimSpace(input.MinimumServerVersion.Value)
	idempotencyKey := strings.TrimSpace(input.IdempotencyKey.Value)
	valid := input.Component.Present && input.TargetVersion.Present && input.MinimumServerVersion.Present && input.IdempotencyKey.Present && input.Confirm.Present &&
		component.valid() && canonicalUUIDPattern.MatchString(idempotencyKey) && input.Confirm.Value == applyConfirmation
	if component == ComponentServer {
		_, targetErr := parseCanonicalServerVersion("target_version", targetVersion)
		valid = valid && targetErr == nil && minimumServerVersion == ""
	} else if component == ComponentAgent {
		_, targetErr := parseCanonicalVersion("target_version", targetVersion)
		_, minimumErr := parseCanonicalVersion("minimum_server_version", minimumServerVersion)
		valid = valid && targetErr == nil && minimumErr == nil
	}
	if !valid {
		writeAPIError(response, http.StatusBadRequest, "invalid_request")
		return
	}
	snapshot, err := service.store.Load(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusInternalServerError, "state_read_failed")
		return
	}
	if _, exists := snapshot.Idempotency[idempotencyKey]; exists {
		service.rotateJobTicket(response, request, component, targetVersion, minimumServerVersion, idempotencyKey)
		return
	}
	if component == ComponentServer && service.directRuntime == nil {
		writeAPIError(response, http.StatusServiceUnavailable, "updater_not_ready")
		return
	}
	if component == ComponentAgent && (service.agentRuntime == nil || service.directRuntime == nil) {
		writeAPIError(response, http.StatusServiceUnavailable, "agent_updater_not_ready")
		return
	}
	if rejection := preflightJob(snapshot); rejection != nil {
		writeAPIError(response, rejection.status, rejection.code)
		return
	}
	if request.Context().Err() != nil {
		return
	}
	releaseHostGate := service.hostGate.BeginMutation()
	defer releaseHostGate()
	if request.Context().Err() != nil {
		return
	}
	currentVersion, runtimeServerVersion, inspectErr := service.inspectJobRuntime(request.Context(), component)
	if inspectErr != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "runtime_status_unavailable")
		return
	}
	current, currentParseErr := parseCanonicalVersion("current_version", currentVersion)
	target, _ := parseCanonicalVersion("target_version", targetVersion)
	if component == ComponentServer {
		current, currentParseErr = parseCanonicalServerVersion("current_version", currentVersion)
		target, _ = parseCanonicalServerVersion("target_version", targetVersion)
		if currentParseErr == nil && strings.HasPrefix(currentVersion, "dev") != strings.HasPrefix(targetVersion, "dev") {
			writeAPIError(response, http.StatusConflict, "target_channel_mismatch")
			return
		}
	}
	if currentParseErr != nil {
		writeAPIError(response, http.StatusServiceUnavailable, "runtime_status_unavailable")
		return
	}
	if !current.LessThan(target) {
		writeAPIError(response, http.StatusConflict, "target_not_newer")
		return
	}
	if component == ComponentAgent {
		server, serverErr := parseCanonicalServerVersion("message-server version", runtimeServerVersion)
		minimum, _ := parseCanonicalVersion("minimum_server_version", minimumServerVersion)
		if serverErr != nil {
			writeAPIError(response, http.StatusServiceUnavailable, "runtime_status_unavailable")
			return
		}
		if strings.HasPrefix(runtimeServerVersion, "dev") || server.LessThan(minimum) {
			writeAPIError(response, http.StatusConflict, "agent_requires_newer_server")
			return
		}
	}

	var ticket JobTicket
	var rejection *mutationRejection
	err = service.store.Update(request.Context(), func(state *RuntimeState) error {
		if _, exists := state.Idempotency[idempotencyKey]; exists {
			var rotateErr error
			ticket, rotateErr = rotatePersistedJobTicket(state, component, targetVersion, minimumServerVersion, idempotencyKey, service.now().UTC())
			return rotateErr
		}
		if hasActiveJob(*state) {
			return rejectMutation(http.StatusConflict, "operation_in_progress")
		}
		if state.DesiredState != DesiredRunning {
			return rejectMutation(http.StatusConflict, "desired_state_not_running")
		}
		jobIDToken, tokenErr := randomToken(18)
		if tokenErr != nil {
			return rejectMutation(http.StatusInternalServerError, "token_generation_failed")
		}
		rawBearer, tokenErr := randomToken(32)
		if tokenErr != nil {
			return rejectMutation(http.StatusInternalServerError, "token_generation_failed")
		}
		now := service.now().UTC()
		job := Job{
			ID:                "job_" + jobIDToken,
			Component:         component,
			Status:            JobQueued,
			BearerTokenHashes: []string{tokenHash(rawBearer)},
			IdempotencyKey:    idempotencyKey,
			CurrentVersion:    currentVersion,
			TargetVersion:     targetVersion,
			CurrentStep:       JobStepValidate,
			TotalSteps:        executionTotalSteps,
			TotalHops:         1,
			ServiceAvailable:  true,
			LastSafeVersion:   currentVersion,
			CreatedAt:         now,
			UpdatedAt:         now,
		}
		if component == ComponentServer {
			job.DirectRelease = &DirectRelease{Version: targetVersion}
		} else {
			job.AgentRelease = &AgentRelease{Version: targetVersion, MinimumServerVersion: minimumServerVersion}
		}
		state.Jobs[job.ID] = job
		state.Idempotency[idempotencyKey] = job.ID
		state.DesiredState = DesiredUpgrading
		suppressWatchdog(state)
		ticket = JobTicket{JobID: job.ID, JobToken: rawBearer, StatusURL: publicJobPath(job.ID), Status: job.Status}
		return nil
	})
	if err != nil {
		if errors.As(err, &rejection) {
			writeAPIError(response, rejection.status, rejection.code)
		} else {
			writeAPIError(response, http.StatusInternalServerError, "state_write_failed")
		}
		return
	}
	service.wakeJobRunner()
	writeJSON(response, http.StatusAccepted, ticket)
}

func (service *Service) inspectJobRuntime(ctx context.Context, component ReleaseComponent) (string, string, error) {
	if component == ComponentServer {
		version, err := service.directRuntime.CurrentVersion(ctx)
		return version, version, err
	}
	status, err := service.agentRuntime.Inspect(ctx)
	if err != nil {
		return "", "", err
	}
	serverVersion, err := service.directRuntime.CurrentVersion(ctx)
	if err != nil {
		return "", "", err
	}
	if status.ServerVersion != serverVersion {
		return "", "", fmt.Errorf("Agent receipt Message Server version does not match the receipt-bound server runtime")
	}
	return status.CurrentVersion, serverVersion, nil
}

func (service *Service) rotateJobTicket(response http.ResponseWriter, request *http.Request, component ReleaseComponent, targetVersion, minimumServerVersion, idempotencyKey string) {
	var ticket JobTicket
	var rejection *mutationRejection
	err := service.store.Update(request.Context(), func(state *RuntimeState) error {
		var rotateErr error
		ticket, rotateErr = rotatePersistedJobTicket(state, component, targetVersion, minimumServerVersion, idempotencyKey, service.now().UTC())
		return rotateErr
	})
	if err != nil {
		if errors.As(err, &rejection) {
			writeAPIError(response, rejection.status, rejection.code)
		} else {
			writeAPIError(response, http.StatusInternalServerError, "state_write_failed")
		}
		return
	}
	writeJSON(response, http.StatusAccepted, ticket)
}

func rotatePersistedJobTicket(state *RuntimeState, component ReleaseComponent, targetVersion, minimumServerVersion, idempotencyKey string, now time.Time) (JobTicket, error) {
	existingID, exists := state.Idempotency[idempotencyKey]
	if !exists {
		return JobTicket{}, rejectMutation(http.StatusNotFound, "idempotency_not_found")
	}
	job, exists := state.Jobs[existingID]
	if !exists {
		return JobTicket{}, rejectMutation(http.StatusInternalServerError, "state_inconsistent")
	}
	if job.Component != component || job.TargetVersion != targetVersion {
		return JobTicket{}, rejectMutation(http.StatusConflict, "idempotency_conflict")
	}
	if component == ComponentAgent && (job.AgentRelease == nil || job.AgentRelease.MinimumServerVersion != minimumServerVersion) {
		return JobTicket{}, rejectMutation(http.StatusConflict, "idempotency_conflict")
	}
	rawBearer, err := randomToken(32)
	if err != nil {
		return JobTicket{}, rejectMutation(http.StatusInternalServerError, "token_generation_failed")
	}
	job.BearerTokenHashes = append(job.BearerTokenHashes, tokenHash(rawBearer))
	job.UpdatedAt = now
	state.Jobs[job.ID] = job
	return JobTicket{JobID: job.ID, JobToken: rawBearer, StatusURL: publicJobPath(job.ID), Status: job.Status}, nil
}

func preflightJob(state RuntimeState) *mutationRejection {
	if hasActiveJob(state) {
		return &mutationRejection{status: http.StatusConflict, code: "operation_in_progress"}
	}
	if state.DesiredState != DesiredRunning {
		return &mutationRejection{status: http.StatusConflict, code: "desired_state_not_running"}
	}
	return nil
}

func (service *Service) controlAuthorized(request *http.Request) bool {
	return constantTokenEqual(service.controlTokenHash, request.Header.Get(controlTokenHeader))
}

func decodeControlRequest(response http.ResponseWriter, request *http.Request, target any, subject string) error {
	decoder := json.NewDecoder(http.MaxBytesReader(response, request.Body, maxRequestBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	return ensureJSONEOF(decoder, subject)
}

func (service *Service) getJob(response http.ResponseWriter, request *http.Request, jobID string) {
	state, err := service.store.Load(request.Context())
	if err != nil {
		writeAPIError(response, http.StatusInternalServerError, "state_read_failed")
		return
	}
	job, ok := state.Jobs[jobID]
	if !ok {
		writeAPIError(response, http.StatusNotFound, "job_not_found")
		return
	}
	bearer := bearerToken(request.Header.Get("Authorization"))
	if !jobTokenAllowed(job, bearer) {
		writeAPIError(response, http.StatusUnauthorized, "job_token_required")
		return
	}
	writeJSON(response, http.StatusOK, publicJobView(job))
}

func publicJobView(job Job) publicJob {
	return publicJob{
		JobID:            job.ID,
		Component:        job.Component,
		Status:           job.Status,
		CurrentVersion:   job.CurrentVersion,
		TargetVersion:    job.TargetVersion,
		CurrentStep:      job.CurrentStep,
		CompletedSteps:   job.CompletedSteps,
		TotalSteps:       job.TotalSteps,
		CompletedHops:    job.CurrentHop,
		TotalHops:        job.TotalHops,
		ServiceAvailable: job.ServiceAvailable,
		LastSafeVersion:  job.LastSafeVersion,
		ErrorCode:        job.ErrorCode,
		ErrorMessage:     job.ErrorMessage,
		CreatedAt:        job.CreatedAt,
		UpdatedAt:        job.UpdatedAt,
	}
}

func (service *Service) servePublicJob(response http.ResponseWriter, request *http.Request) {
	response.Header().Set("Access-Control-Allow-Origin", "*")
	response.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
	response.Header().Set("Access-Control-Allow-Headers", "Accept, Authorization, Content-Type")
	if request.Method == http.MethodOptions {
		response.WriteHeader(http.StatusNoContent)
		return
	}
	remainder := strings.TrimPrefix(request.URL.Path, publicJobsPrefix)
	parts := strings.Split(remainder, "/")
	if len(parts) == 1 && parts[0] != "" {
		if request.Method != http.MethodGet {
			writeAPIError(response, http.StatusMethodNotAllowed, "method_not_allowed")
			return
		}
		service.getJob(response, request, parts[0])
		return
	}
	writeAPIError(response, http.StatusNotFound, "job_not_found")
}

type mutationRejection struct {
	status int
	code   string
}

func (rejection *mutationRejection) Error() string { return rejection.code }

func rejectMutation(status int, code string) error {
	return &mutationRejection{status: status, code: code}
}

func publicJobPath(jobID string) string {
	return publicJobsPrefix + jobID
}

func tokenHash(token string) string {
	digest := sha256.Sum256([]byte(token))
	return hex.EncodeToString(digest[:])
}

func constantTokenEqual(expectedHash, candidate string) bool {
	candidateHash := tokenHash(candidate)
	return subtle.ConstantTimeCompare([]byte(expectedHash), []byte(candidateHash)) == 1
}

func jobTokenAllowed(job Job, rawToken string) bool {
	if rawToken == "" {
		return false
	}
	candidateHash := tokenHash(rawToken)
	for _, expectedHash := range job.BearerTokenHashes {
		if subtle.ConstantTimeCompare([]byte(expectedHash), []byte(candidateHash)) == 1 {
			return true
		}
	}
	return false
}

func randomToken(size int) (string, error) {
	data := make([]byte, size)
	if _, err := io.ReadFull(rand.Reader, data); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(data), nil
}

func bearerToken(header string) string {
	parts := strings.SplitN(strings.TrimSpace(header), " ", 2)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return ""
	}
	return strings.TrimSpace(parts[1])
}

func writeAPIError(response http.ResponseWriter, status int, message string) {
	writeJSON(response, status, map[string]string{"error": message})
}

func writeJSON(response http.ResponseWriter, status int, value any) {
	response.Header().Set("Content-Type", "application/json")
	response.WriteHeader(status)
	_ = json.NewEncoder(response).Encode(value)
}
