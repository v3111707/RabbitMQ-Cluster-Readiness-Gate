package main

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"cluster-readiness-gate/internal/config"
)

const powerDNSUserAgent = "PowerDNS Authoritative Server/4.9.0"

func TestRunRejectsInvalidConfiguration(t *testing.T) {
	t.Setenv(config.EnvPrefix+"PORT", "70000")

	if code := run(); code != 1 {
		t.Fatalf("run() = %d, want 1 for an out-of-range port", code)
	}
}

func TestRunFailsWhenThePortIsTaken(t *testing.T) {
	occupied, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	defer occupied.Close()

	upstream := readyUpstream(t, nil)
	setEnv(t, occupied.Addr().(*net.TCPAddr).Port, upstream.URL)

	select {
	case code := <-runAsync():
		if code != 1 {
			t.Fatalf("run() = %d, want 1 when the listener cannot bind", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run() did not return after the listener failed")
	}
}

func TestRunFailsWhenTheMetricsPortIsTaken(t *testing.T) {
	occupied, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	defer occupied.Close()

	upstream := readyUpstream(t, nil)
	port := freePort(t)
	setEnv(t, port, upstream.URL)
	t.Setenv(config.EnvPrefix+"METRICS_PORT", fmt.Sprint(occupied.Addr().(*net.TCPAddr).Port))

	select {
	case code := <-runAsync():
		if code != 1 {
			t.Fatalf("run() = %d, want 1 when the metrics listener cannot bind", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run() did not return after the metrics listener failed")
	}

	// The readiness listener was bound first; it must not outlive the failure.
	released, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		t.Fatalf("readiness port %d is still bound after the failed start: %v", port, err)
	}
	released.Close()
}

// TestRunLogsQuestionableConfiguration covers the start-up advisory end to end:
// config.Warnings has its own tests, but nothing otherwise proves run() emits
// what it produces. A taken port makes run() return without needing a signal.
func TestRunLogsQuestionableConfiguration(t *testing.T) {
	occupied, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	defer occupied.Close()

	upstream := readyUpstream(t, nil)
	setEnv(t, occupied.Addr().(*net.TCPAddr).Port, upstream.URL)
	// Leaves no slack over CHECK_INTERVAL + CHECK_TIMEOUT.
	t.Setenv(config.EnvPrefix+"STALE_AFTER", "1s")
	t.Setenv(config.EnvPrefix+"LOG_LEVEL", "warn")

	out := captureStdout(t, func() {
		if code := run(); code != 1 {
			t.Errorf("run() = %d, want 1 when the listener cannot bind", code)
		}
	})

	if !strings.Contains(out, "questionable configuration") {
		t.Errorf("start-up log did not carry the advisory:\n%s", out)
	}
	if !strings.Contains(out, "STALE_AFTER") {
		t.Errorf("advisory did not name the offending variable:\n%s", out)
	}
}

// readyUpstream is a stand-in for the RabbitMQ management API that always
// reports the node as ready. onProbe, when set, is called per request.
func readyUpstream(t *testing.T, onProbe func()) *httptest.Server {
	t.Helper()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if onProbe != nil {
			onProbe()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	t.Cleanup(upstream.Close)
	return upstream
}

// setEnv configures run() through the environment and returns the metrics port
// it picked.
func setEnv(t *testing.T, port int, checkURL string) (metricsPort int) {
	t.Helper()

	t.Setenv(config.EnvPrefix+"PORT", fmt.Sprint(port))
	// Two calls to freePort may hand out the same port once the first one is
	// released, and equal ports are a configuration error.
	metricsPort = freePort(t)
	for metricsPort == port {
		metricsPort = freePort(t)
	}
	t.Setenv(config.EnvPrefix+"METRICS_PORT", fmt.Sprint(metricsPort))
	t.Setenv(config.EnvPrefix+"CHECK_URL", checkURL)
	t.Setenv(config.EnvPrefix+"CHECK_INTERVAL", "1s")
	t.Setenv(config.EnvPrefix+"LOG_LEVEL", "error")
	return metricsPort
}

func runAsync() chan int {
	done := make(chan int, 1)
	go func() { done <- run() }()
	return done
}

func statusOf(client *http.Client, url, userAgent string) int {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return 0
	}
	req.Header.Set("User-Agent", userAgent)

	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func freePort(t *testing.T) int {
	t.Helper()

	ln, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port
}

// captureStdout redirects os.Stdout for the duration of fn, which is where run()
// points its logger.
func captureStdout(t *testing.T, fn func()) string {
	t.Helper()

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	original := os.Stdout
	os.Stdout = w

	// Drained concurrently so a long start-up log cannot fill the pipe buffer
	// and deadlock the code under test.
	captured := make(chan string, 1)
	go func() {
		var sb strings.Builder
		_, _ = io.Copy(&sb, r)
		captured <- sb.String()
	}()

	defer func() {
		os.Stdout = original
		_ = w.Close()
	}()
	fn()

	os.Stdout = original
	_ = w.Close()
	out := <-captured
	_ = r.Close()
	return out
}
