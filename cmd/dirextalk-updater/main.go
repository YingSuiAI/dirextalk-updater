package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/YingSuiAI/dirextalk-updater/internal/buildinfo"
	"github.com/YingSuiAI/dirextalk-updater/internal/updater"
)

func main() {
	configPath := flag.String("config", "/etc/dirextalk-updater/config.json", "root-owned updater configuration")
	flag.Parse()
	command := "serve"
	if flag.NArg() > 0 {
		command = flag.Arg(0)
	}
	var err error
	switch command {
	case "serve":
		if err = updater.CheckSupportedHost(); err != nil {
			break
		}
		err = runServer(*configPath)
	case "version":
		err = writeVersion()
	default:
		err = fmt.Errorf("unknown command %q", command)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "dirextalk-updater:", err)
		os.Exit(1)
	}
}

func writeVersion() error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(buildinfo.Current())
}

type productionRuntime interface {
	updater.DirectUpdateJobRuntime
	updater.AgentJobRuntime
}

func newProductionService(store *updater.StateStore, controlToken string, runtime productionRuntime) (*updater.Service, *updater.HostOperationGate, error) {
	engine := updater.NewJobEngine(store, nil)
	engine.SetAgentRuntime(runtime)
	engine.SetDirectRuntime(runtime)
	hostGate := updater.NewHostOperationGate()
	service, err := updater.NewService(
		store,
		controlToken,
		updater.WithDirectJobRuntime(runtime),
		updater.WithAgentJobRuntime(runtime),
		updater.WithJobEngine(engine),
		updater.WithHostOperationGate(hostGate),
	)
	return service, hostGate, err
}

func runServer(configPath string) error {
	config, controlToken, err := loadRuntimeConfig(configPath)
	if err != nil {
		return err
	}
	store := updater.NewStateStore(filepath.Join(config.StateDir, "runtime.json"))
	splitRuntime := updater.NewSplitAgentRuntime()
	service, hostGate, err := newProductionService(store, controlToken, splitRuntime)
	if err != nil {
		return err
	}
	watchdog := updater.NewWatchdog(store, splitRuntime, hostGate)
	watchdog.SetLogger(log.Printf)
	listener, err := updater.ListenUnix(config.SocketPath)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := &http.Server{Handler: service.Handler(), ReadHeaderTimeout: 5 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go service.RunJobs(ctx)
	go watchdog.Run(ctx)
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve updater API: %w", err)
	}
	return nil
}

func loadRuntimeConfig(configPath string) (updater.Config, string, error) {
	config, err := updater.LoadConfigFile(configPath)
	if err != nil {
		return updater.Config{}, "", err
	}
	controlToken, err := updater.LoadControlToken(config.ControlTokenFile)
	if err != nil {
		return updater.Config{}, "", err
	}
	return config, controlToken, nil
}
