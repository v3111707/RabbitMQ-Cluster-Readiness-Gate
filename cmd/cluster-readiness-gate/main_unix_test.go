//go:build unix

// The integration tests below drive run() to completion, and the only way out
// of run() is a signal. syscall.Kill does not exist on Windows, so they are
// kept apart from the rest of the package's tests.

package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"cluster-readiness-gate/internal/config"
	"cluster-readiness-gate/internal/logtest"
)

func TestRunServesReadinessUntilSigterm(t *testing.T) {
	var probes logtest.Counter
	upstream := readyUpstream(t, probes.Inc)

	port := freePort(t)
	setEnv(t, port, upstream.URL)
	done := runAsync()

	url := fmt.Sprintf("http://127.0.0.1:%d/ready-to-serve", port)
	client := &http.Client{Timeout: 2 * time.Second}
	logtest.WaitFor(t, 10*time.Second, "the gate to report ready", func() bool {
		return statusOf(client, url, powerDNSUserAgent) == http.StatusOK
	})

	// Serving must read the retained result, never the upstream: a 1s polling
	// interval cannot account for more than a probe or two while this runs.
	before := probes.Value()
	for i := range 50 {
		if got := statusOf(client, url, powerDNSUserAgent); got != http.StatusOK {
			t.Fatalf("request %d: status = %d, want 200", i, got)
		}
	}
	if extra := probes.Value() - before; extra > 2 {
		t.Errorf("upstream was probed %d times while serving 50 requests, want the retained result to be reused", extra)
	}

	shutdown(t, done)

	released, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		t.Fatalf("port %d is still bound after shutdown: %v", port, err)
	}
	released.Close()
}

// TestRunAnswersNotReadyWhenTheResultGoesStale drives the staleness path through
// the real HTTP server. Every probe after the first hangs, so the retained
// result stays "ready" while ageing past STALE_AFTER: only staleness can turn
// the answer into a 503 here.
func TestRunAnswersNotReadyWhenTheResultGoesStale(t *testing.T) {
	release := make(chan struct{})
	var once sync.Once
	t.Cleanup(func() { once.Do(func() { close(release) }) })

	var mu sync.Mutex
	probed := false

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		first := !probed
		probed = true
		mu.Unlock()

		if !first {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	t.Cleanup(upstream.Close)

	port := freePort(t)
	setEnv(t, port, upstream.URL)
	t.Setenv(config.EnvPrefix+"CHECK_INTERVAL", "100ms")
	// Long enough that the hanging probe never times out and stores a result of
	// its own, which would be a different reason for answering 503.
	t.Setenv(config.EnvPrefix+"CHECK_TIMEOUT", "60s")
	t.Setenv(config.EnvPrefix+"STALE_AFTER", "300ms")

	done := runAsync()

	url := fmt.Sprintf("http://127.0.0.1:%d/ready-to-serve", port)
	client := &http.Client{Timeout: 2 * time.Second}
	logtest.WaitFor(t, 10*time.Second, "the gate to report ready", func() bool {
		return statusOf(client, url, powerDNSUserAgent) == http.StatusOK
	})
	logtest.WaitFor(t, 10*time.Second, "the retained result to go stale", func() bool {
		return statusOf(client, url, powerDNSUserAgent) == http.StatusServiceUnavailable
	})

	once.Do(func() { close(release) })
	shutdown(t, done)
}

// TestRunExposesMetrics scrapes the metrics port of a running gate, without a
// PowerDNS User-Agent: the caller filter of the readiness port does not apply.
func TestRunExposesMetrics(t *testing.T) {
	upstream := readyUpstream(t, nil)

	port := freePort(t)
	metricsPort := setEnv(t, port, upstream.URL)
	done := runAsync()

	url := fmt.Sprintf("http://127.0.0.1:%d/ready-to-serve", port)
	client := &http.Client{Timeout: 2 * time.Second}
	logtest.WaitFor(t, 10*time.Second, "the gate to report ready", func() bool {
		return statusOf(client, url, powerDNSUserAgent) == http.StatusOK
	})

	resp, err := client.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", metricsPort))
	if err != nil {
		t.Fatalf("scrape failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read scrape: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape status = %d, want 200", resp.StatusCode)
	}
	for _, want := range []string{
		"\nrmq_gate_ready 1\n",
		"\nrmq_gate_failure_threshold 1\n",
		"\nrmq_gate_build_info{",
		`rmq_gate_responses_total{code="200",reason="ready"} 1`,
		`rmq_gate_probes_total{result="ok"}`,
		"\ngo_goroutines ",
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("scrape lacks %q", want)
		}
	}

	shutdown(t, done)

	released, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", metricsPort))
	if err != nil {
		t.Fatalf("metrics port %d is still bound after shutdown: %v", metricsPort, err)
	}
	released.Close()
}

// TestRunStopsCleanlyWithASilentMetricsConnection opens a connection that never
// sends a request. It must not hold the shutdown up to its timeout, which would
// also turn the exit status into 1.
func TestRunStopsCleanlyWithASilentMetricsConnection(t *testing.T) {
	upstream := readyUpstream(t, nil)

	port := freePort(t)
	metricsPort := setEnv(t, port, upstream.URL)
	done := runAsync()

	client := &http.Client{Timeout: 2 * time.Second}
	metricsURL := fmt.Sprintf("http://127.0.0.1:%d/metrics", metricsPort)
	logtest.WaitFor(t, 10*time.Second, "the metrics port to answer", func() bool {
		return statusOf(client, metricsURL, "") == http.StatusOK
	})

	silent, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", metricsPort))
	if err != nil {
		t.Fatalf("dial the metrics port: %v", err)
	}
	defer silent.Close()
	// Only a connection the server has accepted can delay its shutdown, and
	// nothing reports the accept, so give it a moment.
	time.Sleep(200 * time.Millisecond)

	started := time.Now()
	shutdown(t, done)
	if took := time.Since(started); took > 4*time.Second {
		t.Errorf("shutdown took %s with a silent connection on the metrics port, want it well under the 5s timeout", took)
	}
}

// shutdown signals the process and waits for run() to return cleanly. The signal
// reaches the whole test binary, so only one run() may be in flight.
func shutdown(t *testing.T, done chan int) {
	t.Helper()

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("run() = %d, want 0 after SIGTERM", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run() did not return after SIGTERM")
	}
}
