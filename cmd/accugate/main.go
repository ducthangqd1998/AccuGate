// Command accugate runs the AccuGate metrics gateway.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ducthangqd1998/AccuGate/internal/config"
	"github.com/ducthangqd1998/AccuGate/internal/server"
	"github.com/ducthangqd1998/AccuGate/internal/version"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], logger)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		logger.Error("accugate stopped", "error", err)
		os.Exit(1)
	}
}

// flagsOutput redirects usage and --version output in tests.
var flagsOutput io.Writer

func run(ctx context.Context, args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("accugate", flag.ContinueOnError)
	if flagsOutput != nil {
		flags.SetOutput(flagsOutput)
	}
	path := flags.String("config", "accugate.yaml", "path to the YAML configuration")
	checkConfig := flags.Bool("check-config", false, "validate configuration and credentials without starting the server")
	showVersion := flags.Bool("version", false, "print the version and exit")
	memoryRatio := flags.Float64("memory-limit-ratio", 0.9, "set the Go memory limit to this fraction of the container memory limit (0 disables; GOMEMLIMIT takes precedence)")
	reloadInterval := flags.Duration("reload-interval", 0, "reload the configuration file when its content changes, checked at this interval (0 disables; SIGHUP always reloads)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return errors.New("unexpected positional arguments")
	}
	if *showVersion {
		_, err := fmt.Fprintln(flags.Output(), version.String())
		return err
	}
	if *reloadInterval < 0 {
		return errors.New("reload-interval must not be negative")
	}
	if *memoryRatio < 0 || *memoryRatio > 1 {
		return errors.New("memory-limit-ratio must be between 0 and 1")
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if *checkConfig {
		logger.Info("configuration is valid", "groups", len(cfg.Groups))
		return nil
	}
	if err := applyMemoryLimit(os.DirFS("/"), *memoryRatio, os.Getenv("GOMEMLIMIT"), logger); err != nil {
		return err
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
	logger.Info("listening", "address", listener.Addr().String(), "tls", cfg.Server.TLS != nil, "groups", len(cfg.Groups), "version", version.Version)

	done := make(chan error, 1)
	if tlsConfig := handler.TLSConfig(); tlsConfig != nil {
		httpServer.TLSConfig = tlsConfig
		go func() { done <- httpServer.ServeTLS(listener, "", "") }()
	} else {
		go func() { done <- httpServer.Serve(listener) }()
	}

	watcher := configWatcher{path: *path, seen: cfg.Digest, handler: handler, logger: logger}
	var poll <-chan time.Time
	if *reloadInterval > 0 {
		ticker := time.NewTicker(*reloadInterval)
		defer ticker.Stop()
		poll = ticker.C
	}
	sweep := time.NewTicker(time.Second)
	defer sweep.Stop()
	for {
		select {
		case err := <-done:
			return fmt.Errorf("serve HTTP: %w", err)
		case <-sweep.C:
			handler.Expire(time.Now())
		case <-reload:
			watcher.reload(true)
		case <-poll:
			watcher.reload(false)
		case <-ctx.Done():
			handler.BeginShutdown()
			return shutdownHTTP(ctx, httpServer, done)
		}
	}
}

// configWatcher applies changes to the configuration file and the token
// files it names. Polling compares content digests, which also detects the
// atomic symlink swap of a Kubernetes ConfigMap or Secret volume. A rejected
// configuration is reported once until its error or content changes.
type configWatcher struct {
	path     string
	seen     [sha256.Size]byte // digest of the last configuration tried
	rejected string            // error of the last rejected load
	handler  *server.Server
	logger   *slog.Logger
}

func (c *configWatcher) reload(forced bool) {
	next, err := config.Load(c.path)
	if err != nil {
		if forced || err.Error() != c.rejected {
			c.logger.Warn("configuration reload rejected", "error", err)
		}
		c.rejected = err.Error()
		return
	}
	if !forced && next.Digest == c.seen {
		return
	}
	c.seen, c.rejected = next.Digest, ""
	if err := c.handler.Reload(next); err != nil {
		c.logger.Warn("configuration reload rejected", "error", err)
		return
	}
	c.logger.Info("configuration reloaded", "groups", len(next.Groups))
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
