// Command accugate runs the AccuGate metrics gateway.
package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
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
	snapshotPath := cfg.Storage.SnapshotPath
	if snapshotPath != "" {
		// Restore before listening, so the server never serves partial state.
		if err := server.CheckSnapshotDir(snapshotPath); err != nil {
			return err
		}
		if _, err := os.Stat(snapshotPath); errors.Is(err, fs.ErrNotExist) {
			logger.Info("no snapshot yet; starting empty", "path", snapshotPath)
		} else {
			restored, err := handler.RestoreSnapshot(snapshotPath)
			if err != nil {
				return err
			}
			logger.Info("snapshot restored", "path", snapshotPath, "series", restored)
		}
	}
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

	watcher := configWatcher{path: *path, applied: cfg.Digest, tried: cfg.Digest, handler: handler, logger: logger}
	var poll <-chan time.Time
	if *reloadInterval > 0 {
		ticker := time.NewTicker(*reloadInterval)
		defer ticker.Stop()
		poll = ticker.C
	}
	snapshots := startSnapshots(ctx, handler, cfg.Storage, logger)
	sweep := time.NewTicker(time.Second)
	defer sweep.Stop()
	for {
		select {
		case err := <-done:
			handler.BeginShutdown()
			return errors.Join(fmt.Errorf("serve HTTP: %w", err), finishSnapshots(ctx, handler, snapshots, logger))
		case <-sweep.C:
			handler.Expire(time.Now())
		case <-reload:
			watcher.reload(true)
		case <-poll:
			watcher.reload(false)
		case <-ctx.Done():
			handler.BeginShutdown()
			err := shutdownHTTP(ctx, httpServer, done)
			return errors.Join(err, finishSnapshots(ctx, handler, snapshots, logger))
		}
	}
}

// finishSnapshots stops periodic snapshots and writes the final one once no
// push can commit, so it holds every acknowledged push. If a push is still
// running after the wait, for example because the HTTP server was closed on
// a shutdown timeout, the snapshot is written anyway and the gap is logged.
func finishSnapshots(ctx context.Context, handler *server.Server, snapshots *snapshotLoop, logger *slog.Logger) error {
	snapshots.stop()
	drain, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := handler.DrainPushes(drain); err != nil {
		logger.Warn("pushes still running at shutdown; the final snapshot may miss them", "error", err)
	}
	return snapshots.final()
}

// snapshotLoop writes periodic snapshots in its own goroutine, so disk I/O
// never delays signal handling, reloads or expiry sweeps.
type snapshotLoop struct {
	handler *server.Server
	storage config.Storage
	logger  *slog.Logger
	cancel  context.CancelFunc
	done    chan struct{}
}

func startSnapshots(ctx context.Context, handler *server.Server, storage config.Storage, logger *slog.Logger) *snapshotLoop {
	loop := &snapshotLoop{handler: handler, storage: storage, logger: logger, done: make(chan struct{})}
	if storage.SnapshotPath == "" {
		close(loop.done)
		loop.cancel = func() {}
		return loop
	}
	ctx, loop.cancel = context.WithCancel(context.WithoutCancel(ctx))
	go func() {
		defer close(loop.done)
		ticker := time.NewTicker(storage.SnapshotInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := handler.SaveSnapshot(storage.SnapshotPath); err != nil {
					logger.Error("snapshot write failed; the previous snapshot is kept", "error", err)
				}
			}
		}
	}()
	return loop
}

// stop ends periodic writes and waits for one in progress to finish.
func (l *snapshotLoop) stop() {
	l.cancel()
	<-l.done
}

// final writes the shutdown snapshot when configured.
func (l *snapshotLoop) final() error {
	if l.storage.SnapshotPath == "" || !l.storage.SnapshotOnShutdown {
		return nil
	}
	if err := l.handler.SaveSnapshot(l.storage.SnapshotPath); err != nil {
		return fmt.Errorf("final snapshot: %w", err)
	}
	l.logger.Info("snapshot written", "path", l.storage.SnapshotPath)
	return nil
}

// configWatcher applies changes to the configuration file and the token
// files it names. Polling compares content digests, which also detects the
// atomic symlink swap of a Kubernetes ConfigMap or Secret volume. A rejected
// configuration is reported once until its error or content changes. A
// configuration rejected only because of live data, such as quotas below
// current usage, is retried at each poll, so it applies once that data
// expires or is deleted.
type configWatcher struct {
	path    string
	applied [sha256.Size]byte // digest of the running configuration
	tried   [sha256.Size]byte // digest of the last configuration passed to Reload
	failed  error             // error of the last attempt, nil after a success
	retry   bool              // the last Reload failure may clear without a file change
	handler *server.Server
	logger  *slog.Logger
}

func (c *configWatcher) reload(forced bool) {
	next, err := config.Load(c.path)
	if err != nil {
		if forced || c.failed == nil || err.Error() != c.failed.Error() {
			c.reject(err)
		}
		// retry still describes the last Reload: if the file returns to that
		// configuration, it is retried as before.
		return
	}
	if !forced && next.Digest == c.applied {
		if c.failed != nil {
			// The file is back to the running configuration.
			c.failed, c.retry = nil, false
			c.handler.ObserveReload(nil)
			c.logger.Info("configuration file matches the running configuration again")
		}
		return
	}
	if !forced && next.Digest == c.tried && c.failed != nil && !c.retry {
		return
	}
	c.tried = next.Digest
	if err := c.handler.Reload(next); err != nil {
		// Every Reload call is an attempt, so it is counted; a repeated
		// error is logged only once.
		repeated := c.failed != nil && err.Error() == c.failed.Error()
		c.failed = err
		c.retry = !errors.Is(err, server.ErrRestartRequired)
		c.handler.ObserveReload(err)
		if forced || !repeated {
			c.logger.Warn("configuration reload rejected", "error", err)
		}
		return
	}
	c.applied, c.failed, c.retry = next.Digest, nil, false
	c.handler.ObserveReload(nil)
	c.logger.Info("configuration reloaded", "groups", len(next.Groups))
}

func (c *configWatcher) reject(err error) {
	c.failed = err
	c.handler.ObserveReload(err)
	c.logger.Warn("configuration reload rejected", "error", err)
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
