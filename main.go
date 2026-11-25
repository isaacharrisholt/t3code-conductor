// t3code-conductor is a T3 Code environment backed by Conductor. T3 Code's desktop, web and
// mobile apps pair with it like any other T3 server, and every thread runs on Conductor.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"syscall"
	"time"

	"github.com/isaacharrisholt/t3code-conductor/contracts"
	"github.com/isaacharrisholt/t3code-conductor/internal/conductor"
	"github.com/isaacharrisholt/t3code-conductor/internal/config"
	"github.com/isaacharrisholt/t3code-conductor/internal/gateway"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "t3code-conductor:", err)
		os.Exit(1)
	}
}

func run() error {
	dir, err := config.Dir()
	if err != nil {
		return err
	}
	configPath := flag.String("config", filepath.Join(dir, "config.toml"), "config file")
	statePath := flag.String("state", filepath.Join(dir, "state.json"), "where paired clients and read state are kept")
	listen := flag.String("listen", "", "address to listen on, overriding the config")
	publicURL := flag.String("public-url", "", "where clients reach the gateway through a proxy, overriding the config")
	verbose := flag.Bool("verbose", false, "log every Conductor and client call")
	version := flag.Bool("version", false, "print the version and exit")
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), "Usage: t3code-conductor [flags]\n\nServes Conductor to T3 Code. Paste the pairing link it prints into T3 Code's Add environment dialog.\n\n")
		flag.PrintDefaults()
	}
	flag.Parse()
	// Name the build by its commit. Go's module version would come from T3 Code's release tags,
	// which this repository's history still carries.
	if info, ok := debug.ReadBuildInfo(); ok && gateway.Version == "dev" {
		for _, s := range info.Settings {
			if s.Key == "vcs.revision" && len(s.Value) >= 10 {
				gateway.Version = "dev-" + s.Value[:10]
			}
		}
	}
	if *version {
		fmt.Printf("t3code-conductor %s (T3 Code contracts %s)\n", gateway.Version, contracts.Tag())
		return nil
	}

	level := slog.LevelInfo
	if *verbose {
		level = slog.LevelDebug
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}
	if *listen != "" {
		cfg.Listen = *listen
	}
	if *publicURL != "" {
		if err := cfg.SetPublicURL(*publicURL); err != nil {
			return err
		}
	}
	store, err := gateway.OpenStore(*statePath)
	if err != nil {
		return fmt.Errorf("opening %s: %w", *statePath, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	hub := gateway.NewHub(cfg, conductor.NewClient(cfg.APIURL, cfg.APIKey), store, log)
	printLink := func(link string) {
		fmt.Printf("\nPair a T3 Code client: paste this link into Add environment (it works once):\n  %s\n\n", link)
	}
	server := gateway.NewServer(hub, cfg.Listen, filepath.Join(dir, "tools"), log, printLink)

	listener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	httpServer := &http.Server{Handler: server.Handler(), ReadHeaderTimeout: 10 * time.Second}
	server.SetBoundAddr(listener.Addr().String())
	go hub.Run(ctx)
	// Rejoin T3 Connect's tunnel if the gateway was linked before it restarted.
	server.Connect().Start()
	defer server.Connect().Stop()
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shutdown)
	}()

	origin := cfg.PublicURL
	if origin == "" {
		origin = "http://" + listener.Addr().String()
	}
	log.Info("serving Conductor to T3 Code", "address", origin, "label", cfg.Label, "hideRules", len(cfg.Hide))
	printLink(server.PairingLink(origin))
	if err := httpServer.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
