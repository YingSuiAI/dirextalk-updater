package updater

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	fixedSplitAgentOutputDir   = "/var/dirextalk-message-server/split"
	fixedSplitAgentUpdatePath  = "/var/dirextalk-message-server/deploy/split-agent/scripts/update-agent-local.sh"
	fixedSplitDirectUpdatePath = "/var/dirextalk-message-server/deploy/split-agent/scripts/update-message-server-local.sh"
	fixedSplitAgentRestartPath = "/var/dirextalk-message-server/deploy/split-agent/scripts/restart-agent-local.sh"
)

type AgentRelease struct {
	Version              string `json:"version"`
	MinimumServerVersion string `json:"minimum_server_version"`
}

func (runtime *SplitAgentRuntime) ObserveWatchdog(ctx context.Context) error {
	_, err := runtime.Inspect(ctx)
	return err
}

func (runtime *SplitAgentRuntime) RepairWatchdog(ctx context.Context) error {
	_, receipt, err := runtime.readProtectedControlFiles()
	if err != nil {
		return err
	}
	messageID, _, err := receiptServiceIDs(receipt)
	if err != nil {
		return err
	}
	if _, err := runtime.runner.Run(ctx, "docker", "start", messageID); err != nil {
		return fmt.Errorf("start receipt-bound message-server: %w", err)
	}
	if err := validateRootExecutable(fixedSplitAgentRestartPath); err != nil {
		return err
	}
	if _, err := runtime.runner.Run(ctx, fixedSplitAgentRestartPath, runtime.outputDir); err != nil {
		return fmt.Errorf("restart receipt-bound Agent runtime: %w", err)
	}
	_, err = runtime.Inspect(ctx)
	return err
}

func (release AgentRelease) Validate() error {
	if _, err := parseCanonicalVersion("agent target version", release.Version); err != nil {
		return err
	}
	if _, err := parseCanonicalVersion("minimum server version", release.MinimumServerVersion); err != nil {
		return err
	}
	return nil
}

type AgentRuntimeStatus struct {
	CurrentVersion string
	ServerVersion  string
}

type AgentUpdateResult int

const (
	AgentUpdateSucceeded AgentUpdateResult = iota
	AgentUpdateNegative
	AgentUpdateFailed
)

type AgentJobRuntime interface {
	InspectForUpdate(context.Context) (AgentRuntimeStatus, error)
	Inspect(context.Context) (AgentRuntimeStatus, error)
	Update(context.Context, AgentRelease) (AgentUpdateResult, error)
}

type agentHostCommandRunner interface {
	Run(context.Context, string, ...string) ([]byte, error)
}

type execAgentHostCommandRunner struct{}

type limitedWriter struct {
	writer    io.Writer
	remaining int64
	exceeded  bool
}

func (writer *limitedWriter) Write(data []byte) (int, error) {
	original := len(data)
	accepted := 0
	if writer.remaining > 0 {
		part := data
		if int64(len(part)) > writer.remaining {
			part = part[:writer.remaining]
		}
		if _, err := writer.writer.Write(part); err != nil {
			return 0, err
		}
		accepted = len(part)
		writer.remaining -= int64(len(part))
	}
	if accepted < original {
		writer.exceeded = true
	}
	return original, nil
}

func (execAgentHostCommandRunner) Run(ctx context.Context, name string, args ...string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	command := exec.Command(name, args...)
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var output bytes.Buffer
	outputWriter := &limitedWriter{writer: &output, remaining: 32 * 1024}
	command.Stdout = outputWriter
	command.Stderr = outputWriter
	if err := command.Start(); err != nil {
		return output.Bytes(), err
	}
	done := make(chan error, 1)
	go func() { done <- command.Wait() }()
	select {
	case err := <-done:
		return output.Bytes(), err
	case <-ctx.Done():
		select {
		case err := <-done:
			return output.Bytes(), err
		default:
		}
		killErr := syscall.Kill(-command.Process.Pid, syscall.SIGKILL)
		waitErr := <-done
		if errors.Is(killErr, syscall.ESRCH) {
			killErr = nil
		}
		return output.Bytes(), errors.Join(ctx.Err(), killErr, waitErr)
	}
}

type SplitAgentRuntime struct {
	outputDir          string
	updatePath         string
	directUpdatePath   string
	runner             agentHostCommandRunner
	validateExecutable func(string) error
}

func NewSplitAgentRuntime() *SplitAgentRuntime {
	return &SplitAgentRuntime{
		outputDir: fixedSplitAgentOutputDir, updatePath: fixedSplitAgentUpdatePath, directUpdatePath: fixedSplitDirectUpdatePath,
		runner: execAgentHostCommandRunner{}, validateExecutable: validateRootExecutable,
	}
}

type DirectUpdateResult string

const (
	DirectUpdateSucceeded DirectUpdateResult = "succeeded"
	DirectUpdateNegative  DirectUpdateResult = "negative"
	DirectUpdateFailed    DirectUpdateResult = "failed"
)

type DirectUpdateJobRuntime interface {
	DirectJobRuntime
	UpdateDirect(context.Context, DirectRelease) (DirectUpdateResult, error)
}

// CurrentVersion exposes the message-server version from the same immutable,
// receipt-bound runtime used for Agent inspection. It never trusts a caller,
// Compose discovery, or a mutable image tag.
func (runtime *SplitAgentRuntime) CurrentVersion(ctx context.Context) (string, error) {
	if runtime == nil || runtime.runner == nil {
		return "", fmt.Errorf("direct runtime is not configured")
	}
	env, receipt, err := runtime.readProtectedControlFiles()
	if err != nil {
		return "", err
	}
	messageVersion, messageRevision, err := expectedReleaseIdentity(env, "DIREXTALK_MESSAGE_SERVER_VERSION", "DIREXTALK_MESSAGE_SOURCE_REVISION", true)
	if err != nil {
		return "", err
	}
	messageRef, err := exactPair(env, "DIREXTALK_MESSAGE_SERVER_IMAGE")
	if err != nil || messageRef != "docker.io/dirextalk/message-server:"+messageVersion {
		return "", fmt.Errorf("protected message-server image reference does not match its recorded version")
	}
	messageID, _, err := receiptServiceIDs(receipt)
	if err != nil {
		return "", err
	}
	return runtime.inspectMessageServer(ctx, messageID, messageRef, messageVersion, messageRevision)
}

func (runtime *SplitAgentRuntime) UpdateDirect(ctx context.Context, release DirectRelease) (DirectUpdateResult, error) {
	if runtime == nil || runtime.runner == nil || runtime.validateExecutable == nil {
		return DirectUpdateFailed, fmt.Errorf("direct runtime is not configured")
	}
	if err := release.Validate(); err != nil {
		return DirectUpdateFailed, err
	}
	if err := runtime.validateExecutable(runtime.directUpdatePath); err != nil {
		return DirectUpdateFailed, err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Minute)
	defer cancel()
	_, err := runtime.runner.Run(ctx, runtime.directUpdatePath, runtime.outputDir, release.Version)
	if err == nil {
		return DirectUpdateSucceeded, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		switch exitErr.ExitCode() {
		case 3:
			return DirectUpdateNegative, nil
		case 1:
			return DirectUpdateFailed, err
		}
	}
	return DirectUpdateFailed, err
}

func (runtime *SplitAgentRuntime) Inspect(ctx context.Context) (AgentRuntimeStatus, error) {
	if runtime == nil || runtime.runner == nil {
		return AgentRuntimeStatus{}, fmt.Errorf("Agent runtime is not configured")
	}
	env, receipt, err := runtime.readProtectedControlFiles()
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	agentVersion, agentRevision, err := expectedReleaseIdentity(env, "DIREXTALK_AGENT_VERSION", "DIREXTALK_AGENT_SOURCE_REVISION", false)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	agentRef, err := exactPair(env, "DIREXTALK_AGENT_IMAGE")
	if err != nil || agentRef != "docker.io/dirextalk/agent:"+agentVersion {
		return AgentRuntimeStatus{}, fmt.Errorf("protected Agent image reference does not match its recorded version")
	}
	messageID, agentIDs, err := receiptServiceIDs(receipt)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	currentVersion, err := runtime.inspectAgentContainers(ctx, agentRef, agentVersion, agentRevision, agentIDs)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	messageVersion, messageRevision, err := expectedReleaseIdentity(env, "DIREXTALK_MESSAGE_SERVER_VERSION", "DIREXTALK_MESSAGE_SOURCE_REVISION", true)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	messageRef, err := exactPair(env, "DIREXTALK_MESSAGE_SERVER_IMAGE")
	if err != nil || messageRef != "docker.io/dirextalk/message-server:"+messageVersion {
		return AgentRuntimeStatus{}, fmt.Errorf("protected message-server image reference does not match its recorded version")
	}
	serverVersion, err := runtime.inspectMessageServer(ctx, messageID, messageRef, messageVersion, messageRevision)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	return AgentRuntimeStatus{CurrentVersion: currentVersion, ServerVersion: serverVersion}, nil
}

// InspectForUpdate verifies the protected Agent release identity without
// turning the current Agent health into an admission gate. This lets the
// protected update wrapper repair a receipt-bound release whose runners are
// unhealthy, while the normal Inspect path remains the post-update and
// watchdog health authority.
func (runtime *SplitAgentRuntime) InspectForUpdate(ctx context.Context) (AgentRuntimeStatus, error) {
	if runtime == nil || runtime.runner == nil {
		return AgentRuntimeStatus{}, fmt.Errorf("Agent runtime is not configured")
	}
	env, receipt, err := runtime.readProtectedControlFiles()
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	agentVersion, agentRevision, err := expectedReleaseIdentity(env, "DIREXTALK_AGENT_VERSION", "DIREXTALK_AGENT_SOURCE_REVISION", false)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	agentRef, err := exactPair(env, "DIREXTALK_AGENT_IMAGE")
	if err != nil || agentRef != "docker.io/dirextalk/agent:"+agentVersion {
		return AgentRuntimeStatus{}, fmt.Errorf("protected Agent image reference does not match its recorded version")
	}
	_, agentIDs, err := receiptServiceIDs(receipt)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	currentVersion, err := runtime.inspectAgentContainerIdentities(ctx, agentRef, agentVersion, agentRevision, agentIDs)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	messageVersion, _, err := expectedReleaseIdentity(env, "DIREXTALK_MESSAGE_SERVER_VERSION", "DIREXTALK_MESSAGE_SOURCE_REVISION", true)
	if err != nil {
		return AgentRuntimeStatus{}, err
	}
	messageRef, err := exactPair(env, "DIREXTALK_MESSAGE_SERVER_IMAGE")
	if err != nil || messageRef != "docker.io/dirextalk/message-server:"+messageVersion {
		return AgentRuntimeStatus{}, fmt.Errorf("protected message-server image reference does not match its recorded version")
	}
	return AgentRuntimeStatus{CurrentVersion: currentVersion, ServerVersion: messageVersion}, nil
}

func (runtime *SplitAgentRuntime) Update(ctx context.Context, release AgentRelease) (AgentUpdateResult, error) {
	if runtime == nil || runtime.runner == nil || runtime.validateExecutable == nil {
		return AgentUpdateFailed, fmt.Errorf("Agent runtime is not configured")
	}
	if err := release.Validate(); err != nil {
		return AgentUpdateFailed, err
	}
	if err := runtime.validateExecutable(runtime.updatePath); err != nil {
		return AgentUpdateFailed, err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Minute)
	defer cancel()
	_, err := runtime.runner.Run(ctx, runtime.updatePath, runtime.outputDir, release.Version, release.MinimumServerVersion)
	if err == nil {
		return AgentUpdateSucceeded, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		switch exitErr.ExitCode() {
		case 3:
			return AgentUpdateNegative, nil
		case 1:
			return AgentUpdateFailed, err
		}
	}
	return AgentUpdateFailed, err
}

func (runtime *SplitAgentRuntime) readProtectedControlFiles() ([]byte, []byte, error) {
	if err := validateRootOwnedDirectoryChain(runtime.outputDir); err != nil {
		return nil, nil, err
	}
	outputInfo, err := os.Lstat(runtime.outputDir)
	if err != nil || !outputInfo.IsDir() || outputInfo.Mode()&os.ModeSymlink != 0 || outputInfo.Mode().Perm() != 0o700 {
		return nil, nil, fmt.Errorf("split Agent output directory is invalid")
	}
	outputStat, ok := outputInfo.Sys().(*syscall.Stat_t)
	if !ok || outputStat.Uid != 0 {
		return nil, nil, fmt.Errorf("split Agent output directory is not root-owned")
	}
	envPath := filepath.Join(runtime.outputDir, ".env")
	manifestPath := filepath.Join(runtime.outputDir, ".manifest")
	receiptPath := filepath.Join(runtime.outputDir, ".cleanup-receipt")
	env, envInfo, err := readProtectedFile(envPath, 0o400)
	if err != nil {
		return nil, nil, err
	}
	manifest, manifestInfo, err := readProtectedFile(manifestPath, 0o400)
	if err != nil {
		return nil, nil, err
	}
	receipt, _, err := readProtectedFile(receiptPath, 0o400)
	if err != nil {
		return nil, nil, err
	}
	if !bytes.HasPrefix(receipt, []byte("# dirextalk-split-cleanup-receipt-v1\n")) {
		return nil, nil, fmt.Errorf("split Agent receipt version is invalid")
	}
	state, err := exactPair(receipt, "state")
	if err != nil || state != "complete" {
		return nil, nil, fmt.Errorf("split Agent receipt is incomplete")
	}
	identity, err := exactPair(receipt, "control.env_identity")
	if err != nil || identity != fileIdentity(envInfo) {
		return nil, nil, fmt.Errorf("split Agent environment identity differs from receipt")
	}
	digest, err := exactPair(receipt, "control.env_sha256")
	if err != nil || digest != sha256Hex(env) {
		return nil, nil, fmt.Errorf("split Agent environment digest differs from receipt")
	}
	manifestIdentity, err := exactPair(receipt, "control.manifest_identity")
	if err != nil || manifestIdentity != fileIdentity(manifestInfo) {
		return nil, nil, fmt.Errorf("split Agent manifest identity differs from receipt")
	}
	manifestDigest, err := exactPair(receipt, "control.manifest_sha256")
	if err != nil || manifestDigest != sha256Hex(manifest) {
		return nil, nil, fmt.Errorf("split Agent manifest digest differs from receipt")
	}
	composeMode, err := exactPair(manifest, "compose_mode")
	if err != nil || composeMode != "production" {
		return nil, nil, fmt.Errorf("split Agent runtime is not a production stack")
	}
	return env, receipt, nil
}

func readProtectedFile(name string, mode os.FileMode) ([]byte, os.FileInfo, error) {
	before, err := os.Lstat(name)
	if err != nil || !before.Mode().IsRegular() || before.Mode()&os.ModeSymlink != 0 || before.Mode().Perm() != mode {
		return nil, nil, fmt.Errorf("protected Agent control file is invalid")
	}
	stat, ok := before.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != 0 {
		return nil, nil, fmt.Errorf("protected Agent control file is not root-owned")
	}
	file, err := os.Open(name)
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()
	after, err := file.Stat()
	if err != nil || !os.SameFile(before, after) {
		return nil, nil, fmt.Errorf("protected Agent control file changed while opening")
	}
	data, err := io.ReadAll(io.LimitReader(file, maxConfigFileBytes+1))
	if err != nil || len(data) > maxConfigFileBytes {
		return nil, nil, fmt.Errorf("protected Agent control file is unreadable")
	}
	return data, after, nil
}

func fileIdentity(info os.FileInfo) string {
	stat := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%d:%d:%d", stat.Dev, stat.Ino, stat.Uid)
}

func exactPair(data []byte, key string) (string, error) {
	prefix := key + "="
	value := ""
	count := 0
	for _, line := range strings.Split(strings.TrimSuffix(string(data), "\n"), "\n") {
		if strings.HasPrefix(line, prefix) {
			count++
			value = strings.TrimPrefix(line, prefix)
		}
	}
	if count != 1 || value == "" {
		return "", fmt.Errorf("protected control file must contain exactly one %s", key)
	}
	return value, nil
}

func receiptServiceIDs(receipt []byte) (string, map[string]string, error) {
	countText, err := exactPair(receipt, "container.count")
	if err != nil {
		return "", nil, err
	}
	count, parseErr := strconv.Atoi(countText)
	if parseErr != nil || strconv.Itoa(count) != countText || count < 4 || count > 1000 {
		return "", nil, fmt.Errorf("receipt container count is invalid")
	}
	messageID := ""
	agents := map[string]string{}
	for index := 0; index < count; index++ {
		service, serviceErr := exactPair(receipt, fmt.Sprintf("container.%d.service", index))
		id, idErr := exactPair(receipt, fmt.Sprintf("container.%d.id", index))
		if serviceErr != nil || idErr != nil || len(id) != 64 || strings.Trim(id, "0123456789abcdef") != "" {
			return "", nil, fmt.Errorf("receipt container identity is invalid")
		}
		switch service {
		case "message-server":
			if messageID != "" {
				return "", nil, fmt.Errorf("receipt contains duplicate message-server identities")
			}
			messageID = id
		case "agent", "extension-runner", "core-runner":
			if agents[service] != "" {
				return "", nil, fmt.Errorf("receipt contains duplicate %s identities", service)
			}
			agents[service] = id
		}
	}
	if messageID == "" || len(agents) != 3 {
		return "", nil, fmt.Errorf("receipt lacks fixed message/Agent services")
	}
	return messageID, agents, nil
}

func (runtime *SplitAgentRuntime) inspectAgentContainers(ctx context.Context, imageRef, expectedVersion, expectedRevision string, ids map[string]string) (string, error) {
	imageID, err := runtime.inspectAgentContainerImage(ctx, imageRef, ids, true)
	if err != nil {
		return "", err
	}
	return runtime.inspectStableImageVersion(ctx, imageID, expectedVersion, expectedRevision)
}

func (runtime *SplitAgentRuntime) inspectAgentContainerIdentities(ctx context.Context, imageRef, expectedVersion, expectedRevision string, ids map[string]string) (string, error) {
	imageID, err := runtime.inspectAgentContainerImage(ctx, imageRef, ids, false)
	if err != nil {
		return "", err
	}
	return runtime.inspectStableImageVersion(ctx, imageID, expectedVersion, expectedRevision)
}

func (runtime *SplitAgentRuntime) inspectAgentContainerImage(ctx context.Context, imageRef string, ids map[string]string, requireHealthy bool) (string, error) {
	imageID := ""
	for _, service := range []string{"agent", "extension-runner", "core-runner"} {
		output, err := runtime.runner.Run(ctx, "docker", "inspect", "--format", "{{.Id}}|{{.Config.Image}}|{{.Image}}|{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}", ids[service])
		if err != nil {
			return "", fmt.Errorf("inspect receipt-bound %s: %w", service, err)
		}
		parts := strings.Split(strings.TrimSpace(string(output)), "|")
		if len(parts) != 5 || parts[0] != ids[service] || parts[1] != imageRef || parts[2] == "" {
			return "", fmt.Errorf("receipt-bound %s does not match the protected image identity", service)
		}
		if requireHealthy && (parts[3] != "running" || parts[4] != "healthy") {
			return "", fmt.Errorf("receipt-bound %s is not healthy on the protected image", service)
		}
		if imageID == "" {
			imageID = parts[2]
		} else if imageID != parts[2] {
			return "", fmt.Errorf("Agent services do not use one image ID")
		}
	}
	return imageID, nil
}

func (runtime *SplitAgentRuntime) inspectMessageServer(ctx context.Context, id, imageRef, expectedVersion, expectedRevision string) (string, error) {
	output, err := runtime.runner.Run(ctx, "docker", "inspect", "--format", "{{.Id}}|{{.Config.Image}}|{{.Image}}|{{.State.Status}}|{{if .State.Health}}{{.State.Health.Status}}{{end}}", id)
	if err != nil {
		return "", fmt.Errorf("inspect receipt-bound message-server: %w", err)
	}
	parts := strings.Split(strings.TrimSpace(string(output)), "|")
	if len(parts) != 5 || parts[0] != id || parts[1] != imageRef || parts[3] != "running" || parts[4] != "healthy" {
		return "", fmt.Errorf("receipt-bound message-server is not healthy on the protected image")
	}
	return runtime.inspectServerImageVersion(ctx, parts[2], expectedVersion, expectedRevision)
}

func (runtime *SplitAgentRuntime) inspectStableImageVersion(ctx context.Context, imageID, expectedVersion, expectedRevision string) (string, error) {
	output, err := runtime.runner.Run(ctx, "docker", "image", "inspect", "--format", `{{index .Config.Labels "org.opencontainers.image.version"}}|{{index .Config.Labels "org.opencontainers.image.revision"}}`, imageID)
	if err != nil {
		return "", err
	}
	version, revision, ok := strings.Cut(strings.TrimSpace(string(output)), "|")
	if !ok || version != expectedVersion || revision != expectedRevision {
		return "", fmt.Errorf("Agent image release identity differs from the protected runtime")
	}
	if _, err := parseCanonicalVersion("OCI image version", version); err != nil {
		return "", err
	}
	return version, nil
}

func (runtime *SplitAgentRuntime) inspectServerImageVersion(ctx context.Context, imageID, expectedVersion, expectedRevision string) (string, error) {
	output, err := runtime.runner.Run(ctx, "docker", "image", "inspect", "--format", `{{index .Config.Labels "org.opencontainers.image.version"}}|{{index .Config.Labels "org.opencontainers.image.revision"}}`, imageID)
	if err != nil {
		return "", err
	}
	version, revision, ok := strings.Cut(strings.TrimSpace(string(output)), "|")
	if !ok || version != expectedVersion || revision != expectedRevision {
		return "", fmt.Errorf("message-server image release identity differs from the protected runtime")
	}
	if _, err := parseCanonicalServerVersion("OCI image version", version); err != nil {
		return "", err
	}
	return version, nil
}

func expectedReleaseIdentity(env []byte, versionKey, revisionKey string, allowDevelopment bool) (string, string, error) {
	version, versionErr := exactPair(env, versionKey)
	revision, revisionErr := exactPair(env, revisionKey)
	if versionErr != nil || revisionErr != nil || len(revision) != 40 || strings.Trim(revision, "0123456789abcdef") != "" {
		return "", "", fmt.Errorf("protected release identity is invalid")
	}
	var err error
	if allowDevelopment {
		_, err = parseCanonicalServerVersion(versionKey, version)
	} else {
		_, err = parseCanonicalVersion(versionKey, version)
	}
	if err != nil {
		return "", "", fmt.Errorf("protected release identity is invalid")
	}
	return version, revision, nil
}

func sha256Hex(data []byte) string {
	digest := sha256.Sum256(data)
	return fmt.Sprintf("%x", digest[:])
}

func validateRootExecutable(name string) error {
	if err := validateRootOwnedDirectoryChain(filepath.Dir(name)); err != nil {
		return err
	}
	info, err := os.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o022 != 0 || info.Mode().Perm()&0o111 == 0 {
		return fmt.Errorf("fixed Agent update adapter is invalid")
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok || stat.Uid != 0 {
		return fmt.Errorf("fixed Agent update adapter is not root-owned")
	}
	return nil
}

func validateRootOwnedDirectoryChain(name string) error {
	clean := filepath.Clean(name)
	if !filepath.IsAbs(clean) || clean == "/" {
		return fmt.Errorf("fixed Agent path is invalid")
	}
	current := string(filepath.Separator)
	for _, component := range strings.Split(strings.TrimPrefix(clean, string(filepath.Separator)), string(filepath.Separator)) {
		current = filepath.Join(current, component)
		info, err := os.Lstat(current)
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm()&0o022 != 0 {
			return fmt.Errorf("fixed Agent path parent is invalid")
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok || stat.Uid != 0 {
			return fmt.Errorf("fixed Agent path parent is not root-owned")
		}
	}
	return nil
}
