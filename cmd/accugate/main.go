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
	"syscall"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/server"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], logger); err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.Error("accugate stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("accugate", flag.ContinueOnError)
	path := flags.String("config", "accugate.yaml", "path to the YAML configuration")
	checkConfig := flags.Bool("check-config", false, "validate configuration and credentials without starting the server")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return errors.New("unexpected positional arguments")
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if *checkConfig {
		logger.Info("configuration is valid", "groups", len(cfg.Groups))
		return nil
	}
	handler := server.New(cfg, logger)
	reload := make(chan os.Signal, 1)
	signal.Notify(reload, syscall.SIGHUP)
	defer signal.Stop(reload)
	timeout := cfg.Server.RequestTimeout
	httpServer := &http.Server{
		Handler: handler, ReadHeaderTimeout: min(5*time.Second, timeout), ReadTimeout: timeout,
		WriteTimeout: timeout, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
	}
	var listenerConfig net.ListenConfig
	listener, err := listenerConfig.Listen(ctx, "tcp", cfg.Server.Listen)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	logger.Info("listening", "address", listener.Addr(), "groups", len(cfg.Groups))

	done := make(chan error, 1)
	go func() { done <- httpServer.Serve(listener) }()

	sweep := time.NewTicker(time.Second)
	defer sweep.Stop()
	for {
		select {
		case err := <-done:
			return fmt.Errorf("serve HTTP: %w", err)
		case <-sweep.C:
			handler.Expire(time.Now())
		case <-reload:
			next, err := config.Load(*path)
			if err == nil {
				err = handler.Reload(next)
			}
			if err != nil {
				logger.Warn("configuration reload rejected", "error", err)
			} else {
				logger.Info("configuration reloaded")
			}
		case <-ctx.Done():
			handler.BeginShutdown()
			return shutdownHTTP(ctx, httpServer, done)
		}
	}
}

func shutdownHTTP(ctx context.Context, httpServer *http.Server, done <-chan error) error {
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	shutdownErr := httpServer.Shutdown(shutdown)
	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, httpServer.Close())
	}
	serveErr := <-done
	if !errors.Is(serveErr, http.ErrServerClosed) {
		return errors.Join(shutdownErr, fmt.Errorf("serve HTTP: %w", serveErr))
	}
	if shutdownErr != nil {
		return fmt.Errorf("shut down HTTP: %w", shutdownErr)
	}
	return nil
}
