// Command cluster-readiness-gate is an HTTP sidecar that reports whether the
// local RabbitMQ node is ready to serve clients. The endpoint is intended
// exclusively for PowerDNS.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"cluster-readiness-gate/internal/checker"
	"cluster-readiness-gate/internal/config"
	"cluster-readiness-gate/internal/server"
)

const shutdownTimeout = 5 * time.Second

func main() {
	os.Exit(run())
}

func run() int {
	cfg, err := config.Load()
	if err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).
			Error("invalid configuration", slog.String("error", err.Error()))
		return 1
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.SlogLevel()}))
	slog.SetDefault(logger)

	logger.Info("starting", slog.Any("config", cfg))
	for _, warning := range cfg.Warnings() {
		logger.Warn("questionable configuration", slog.String("warning", warning))
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()

	gate := checker.New(cfg, logger)
	srv := server.New(cfg, gate, logger)
	metricsSrv := server.NewMetrics(cfg, newRegistry(gate, srv), logger)

	// Bind before announcing the address: with ListenAndServe the "listening"
	// line is written even when the port turns out to be taken.
	listener, err := listen(logger, srv.Addr)
	if err != nil {
		return 1
	}
	metricsListener, err := listen(logger, metricsSrv.Addr)
	if err != nil {
		_ = listener.Close()
		return 1
	}
	logger.Info("listening",
		slog.String("addr", listener.Addr().String()),
		slog.String("path", cfg.Path),
	)
	logger.Info("listening",
		slog.String("addr", metricsListener.Addr().String()),
		slog.String("path", server.MetricsPath),
	)

	var wg sync.WaitGroup
	wg.Go(func() {
		logger.Debug("readiness poller started",
			slog.String("check_url", cfg.CheckURL),
			slog.String("interval", cfg.CheckInterval.String()),
		)
		gate.Run(ctx)
		logger.Debug("readiness poller stopped")
	})

	// Either server failing ends the process: Serve only returns early when
	// the listener breaks, and a gate without its port is no gate at all.
	serveErr := make(chan error, 2)
	serve := func(s interface{ Serve(net.Listener) error }, l net.Listener) {
		go func() {
			if err := s.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
				serveErr <- fmt.Errorf("%s: %w", l.Addr(), err)
			}
		}()
	}
	serve(srv, listener)
	serve(metricsSrv, metricsListener)

	exitCode := 0
	select {
	case <-ctx.Done():
		logger.Info("shutdown requested")
	case err := <-serveErr:
		logger.Error("http server failed", slog.String("error", err.Error()))
		exitCode = 1
		stop()
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	// Concurrently: each server gets the whole timeout, not what the other
	// one left of it.
	var failed atomic.Bool
	var servers sync.WaitGroup
	for _, s := range []*http.Server{srv.Server, metricsSrv.Server} {
		servers.Go(func() {
			if err := s.Shutdown(shutdownCtx); err != nil {
				logger.Error("graceful shutdown failed",
					slog.String("addr", s.Addr),
					slog.String("error", err.Error()),
				)
				failed.Store(true)
				return
			}
			logger.Debug("http server closed", slog.String("addr", s.Addr))
		})
	}
	servers.Wait()
	if failed.Load() {
		exitCode = 1
	}

	logger.Debug("waiting for the readiness poller to stop")
	if !waitTimeout(&wg, shutdownTimeout) {
		// The poller only lingers if something it depends on is wedged, stdout
		// included. Exiting late beats waiting for the kubelet to send SIGKILL.
		logger.Warn("readiness poller did not stop in time",
			slog.String("timeout", shutdownTimeout.String()))
	}
	logger.Info("stopped", slog.Int("exit_code", exitCode))
	return exitCode
}

// listen binds addr, logging the failure.
func listen(logger *slog.Logger, addr string) (net.Listener, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("listener failed to bind",
			slog.String("addr", addr),
			slog.String("error", err.Error()),
		)
	}
	return listener, err
}

// newRegistry gathers everything the metrics server exposes. A registry of its
// own, rather than the global default, keeps that set explicit.
func newRegistry(gate, srv prometheus.Collector) *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		buildInfo(),
		gate,
		srv,
	)
	return reg
}

// buildInfo exports rmq_gate_build_info, a constant 1 whose labels identify
// the binary. The Go toolchain records the module version and the commit at
// build time, so no linker flags are needed; a binary built without them, such
// as a test binary, reports "unknown".
func buildInfo() prometheus.Collector {
	version, revision, goVersion := "unknown", "unknown", runtime.Version()
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Version != "" {
			version = info.Main.Version
		}
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				revision = setting.Value
			}
		}
	}

	g := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "rmq_gate_build_info",
		Help: "Always 1; the labels identify the running binary.",
		ConstLabels: prometheus.Labels{
			"version":   version,
			"revision":  revision,
			"goversion": goVersion,
		},
	})
	g.Set(1)
	return g
}

// waitTimeout waits for wg, reporting false if it is still outstanding after d.
func waitTimeout(wg *sync.WaitGroup, d time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}
