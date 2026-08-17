package updater

import (
	"strings"
	"testing"
)

func TestLoadConfigAcceptsOnlyUpdaterOwnedPaths(t *testing.T) {
	config, err := LoadConfig(strings.NewReader(`{
		"schema_version": 1,
		"state_dir": "/var/lib/dirextalk-updater",
		"socket_path": "/run/dirextalk-updater/http.sock",
		"control_token_file": "/etc/dirextalk-updater/control-token",
		"watchdog_enabled": false
	}`))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if config.StateDir != "/var/lib/dirextalk-updater" || config.SocketPath != "/run/dirextalk-updater/http.sock" {
		t.Fatalf("unexpected config: %#v", config)
	}
	if config.WatchdogEnabled {
		t.Fatalf("watchdog must be disabled unless root configuration explicitly enables it: %#v", config)
	}
}

func TestLoadConfigEnablesWatchdogOnlyWhenExplicitlyConfigured(t *testing.T) {
	config, err := LoadConfig(strings.NewReader(`{
		"schema_version": 1,
		"state_dir": "/var/lib/dirextalk-updater",
		"socket_path": "/run/dirextalk-updater/http.sock",
		"control_token_file": "/etc/dirextalk-updater/control-token",
		"watchdog_enabled": true
	}`))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if !config.WatchdogEnabled {
		t.Fatalf("explicit watchdog enablement was lost: %#v", config)
	}
}

func TestLoadConfigRejectsInfrastructureAndUnknownFields(t *testing.T) {
	for _, field := range []string{"runtime_layout", "caddy_mode", "compose_project", "shell", "compose_path", "service", "image", "digest"} {
		t.Run(field, func(t *testing.T) {
			_, err := LoadConfig(strings.NewReader(`{
				"schema_version": 1,
				"state_dir": "/var/lib/dirextalk-updater",
				"socket_path": "/run/dirextalk-updater/http.sock",
				"control_token_file": "/etc/dirextalk-updater/control-token",
				"` + field + `": "attacker-controlled"
			}`))
			if err == nil || !strings.Contains(err.Error(), "unknown field") {
				t.Fatalf("expected unknown %s field rejection, got %v", field, err)
			}
		})
	}
}

func TestConfigRejectsPathsOutsideUpdaterRoots(t *testing.T) {
	_, err := LoadConfig(strings.NewReader(`{
		"schema_version": 1,
		"state_dir": "/tmp/updater",
		"socket_path": "/tmp/http.sock",
		"control_token_file": "/tmp/token"
	}`))
	if err == nil {
		t.Fatal("expected unsafe updater paths to be rejected")
	}
}
