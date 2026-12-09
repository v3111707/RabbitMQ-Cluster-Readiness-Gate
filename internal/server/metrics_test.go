package server

import (
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"cluster-readiness-gate/internal/checker"
	"cluster-readiness-gate/internal/config"
	"cluster-readiness-gate/internal/logtest"
)

const readinessURL = "http://gate/ready-to-serve"

func TestResponsesAreCountedByCodeAndReason(t *testing.T) {
	tests := []struct {
		gate   *stubGate
		code   string
		reason string
	}{
		{&stubGate{ready: true}, "200", checker.ReasonReady},
		{&stubGate{}, "503", checker.ReasonNotReady},
		{&stubGate{reason: checker.ReasonStale}, "503", checker.ReasonStale},
		{&stubGate{reason: checker.ReasonNoResult}, "503", checker.ReasonNoResult},
	}

	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			h := newHandler(t, tt.gate, logtest.New())
			for range 3 {
				serve(h, request(t, http.MethodGet, readinessURL, powerDNSUserAgent))
			}

			if got := testutil.ToFloat64(h.metrics.responses.WithLabelValues(tt.code, tt.reason)); got != 3 {
				t.Errorf(`rmq_gate_responses_total{code=%q,reason=%q} = %v, want 3`, tt.code, tt.reason, got)
			}
			if got := testutil.CollectAndCount(h.metrics.responses); got != 4 {
				t.Errorf("rmq_gate_responses_total has %d series, want only the 4 pre-initialised ones", got)
			}
		})
	}
}

// TestEveryRejectionIsCounted shows what the metric adds over the log: the log
// stands for a burst with one line, the counter keeps every rejection.
func TestEveryRejectionIsCounted(t *testing.T) {
	logs := logtest.New()
	h := newHandler(t, &stubGate{ready: true}, logs)

	for range 5 {
		serve(h, request(t, http.MethodGet, readinessURL, "curl/8.12.1"))
	}
	serve(h, request(t, http.MethodPost, readinessURL, powerDNSUserAgent))
	serve(h, request(t, http.MethodGet, "http://gate/elsewhere", powerDNSUserAgent))

	if got := testutil.ToFloat64(h.metrics.rejected.WithLabelValues(rejectedUserAgent)); got != 5 {
		t.Errorf(`rmq_gate_rejected_requests_total{reason="user_agent"} = %v, want 5`, got)
	}
	if got := len(logs.At(slog.LevelWarn)); got != 1 {
		t.Errorf("WARN records = %d, want the burst rate limited to 1", got)
	}
	if got := testutil.ToFloat64(h.metrics.rejected.WithLabelValues(rejectedMethodPath)); got != 2 {
		t.Errorf(`rmq_gate_rejected_requests_total{reason="method_path"} = %v, want 2`, got)
	}
	if got := testutil.ToFloat64(h.metrics.rejected.WithLabelValues(rejectedAuthToken)); got != 0 {
		t.Errorf(`rmq_gate_rejected_requests_total{reason="auth_token"} = %v, want 0`, got)
	}
}

func TestRejectedTokenIsCounted(t *testing.T) {
	cfg := &config.Config{Path: "/ready-to-serve", AuthToken: "0123456789abcdef-token"}
	h := New(cfg, &stubGate{ready: true}, slog.New(slog.DiscardHandler)).Handler.(*handler)

	serve(h, request(t, http.MethodGet, readinessURL, powerDNSUserAgent))

	if got := testutil.ToFloat64(h.metrics.rejected.WithLabelValues(rejectedAuthToken)); got != 1 {
		t.Errorf(`rmq_gate_rejected_requests_total{reason="auth_token"} = %v, want 1`, got)
	}
}

func TestConnectionsAreCounted(t *testing.T) {
	srv := New(&config.Config{Path: "/ready-to-serve"}, &stubGate{ready: true}, slog.New(slog.DiscardHandler))
	srv.maxConnsPerAddr = 1
	addr := startServer(t, srv)

	held := dial(t, addr)
	logtest.WaitFor(t, time.Second, "the held connection to be counted", func() bool {
		return testutil.ToFloat64(srv.metrics.open) == 1
	})

	over := dial(t, addr)
	// Returns once the server closes the connection over the limit.
	_ = over.SetReadDeadline(time.Now().Add(readHeaderTimeout / 2))
	_, _ = over.Read(make([]byte, 1))
	if got := testutil.ToFloat64(srv.metrics.refused.WithLabelValues(limitPerAddress)); got != 1 {
		t.Errorf(`rmq_gate_refused_connections_total{limit="per_address"} = %v, want 1`, got)
	}
	if got := testutil.ToFloat64(srv.metrics.refused.WithLabelValues(limitTotal)); got != 0 {
		t.Errorf(`rmq_gate_refused_connections_total{limit="total"} = %v, want 0`, got)
	}

	_ = held.Close()
	logtest.WaitFor(t, 5*time.Second, "the open connection gauge to return to 0", func() bool {
		return testutil.ToFloat64(srv.metrics.open) == 0
	})
}

func TestServerCollectorIsConsistent(t *testing.T) {
	srv := New(&config.Config{Path: "/ready-to-serve"}, &stubGate{}, slog.New(slog.DiscardHandler))

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(srv)
	if _, err := reg.Gather(); err != nil {
		t.Fatalf("gather: %v", err)
	}
}

func TestMetricsServer(t *testing.T) {
	srv := New(&config.Config{Path: "/ready-to-serve"}, &stubGate{ready: true}, slog.New(slog.DiscardHandler))
	reg := prometheus.NewRegistry()
	reg.MustRegister(srv)

	metrics := NewMetrics(&config.Config{MetricsPort: 9091}, reg, slog.New(slog.DiscardHandler))
	if metrics.Addr != "0.0.0.0:9091" {
		t.Errorf("Addr = %q, want 0.0.0.0:9091", metrics.Addr)
	}
	if metrics.ReadHeaderTimeout == 0 || metrics.WriteTimeout == 0 {
		t.Error("metrics server timeouts are unset, want non-zero timeouts")
	}

	ts := httptest.NewServer(metrics.Handler)
	defer ts.Close()

	// No PowerDNS User-Agent: the caller filter does not apply here.
	resp, err := http.Get(ts.URL + MetricsPath)
	if err != nil {
		t.Fatalf("scrape failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("scrape status = %d, want 200", resp.StatusCode)
	}
	if !strings.Contains(string(body), "rmq_gate_responses_total") {
		t.Errorf("scrape body lacks rmq_gate_responses_total:\n%s", body)
	}

	resp, err = http.Get(ts.URL + "/ready-to-serve")
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status on another path = %d, want 404", resp.StatusCode)
	}

	resp, err = http.Post(ts.URL+MetricsPath, "text/plain", nil)
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("status of a POST = %d, want 405", resp.StatusCode)
	}
}

// TestMetricsServerCapsConnections holds idle connections open on the metrics
// port. It answers any caller on the connections it accepts, but must not
// accept without bound: the process is the one the readiness port lives in.
// Every test connection comes from 127.0.0.1, so the per-address cap trips.
func TestMetricsServerCapsConnections(t *testing.T) {
	logs := logtest.New()
	metrics := NewMetrics(&config.Config{MetricsPort: 9091}, prometheus.NewRegistry(), logs.Logger())

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = metrics.Serve(listener) }()
	t.Cleanup(func() { _ = metrics.Close() })
	addr := listener.Addr().String()

	var held net.Conn
	for range metricsMaxConnsPerAddr {
		held = dial(t, addr)
	}
	// A read that times out proves the server is holding the connection.
	_ = held.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := held.Read(make([]byte, 1)); !isTimeout(err) {
		t.Fatalf("connection within the limit: read error = %v, want it held open", err)
	}

	over := dial(t, addr)
	// Well inside metricsTimeout, so only the limit can have closed it.
	_ = over.SetReadDeadline(time.Now().Add(metricsTimeout / 2))
	if n, err := over.Read(make([]byte, 1)); n != 0 || isTimeout(err) {
		t.Fatalf("connection over the limit: read = %d bytes, %v; want it closed at once", n, err)
	}

	logtest.WaitFor(t, time.Second, "the refused connection to be logged", func() bool {
		return len(logs.At(slog.LevelWarn)) == 1
	})
	warning := logs.At(slog.LevelWarn)[0]
	if got := logtest.AttrValue(warning, "limit").String(); got != limitPerAddress {
		t.Errorf("limit = %q, want %q", got, limitPerAddress)
	}
	if got := logtest.AttrValue(warning, "local_addr").String(); got != addr {
		t.Errorf("local_addr = %q, want %q to tell the port apart", got, addr)
	}

	// Unlike the readiness port, an accepted connection is not muted.
	_ = held.SetDeadline(time.Now().Add(metricsTimeout))
	_, _ = io.WriteString(held, "GET /metrics HTTP/1.1\r\nHost: gate\r\nConnection: close\r\n\r\n")
	got, _ := io.ReadAll(held)
	if !strings.HasPrefix(string(got), "HTTP/1.1 200") {
		t.Errorf("scrape on an accepted connection answered %q, want 200", firstLine(string(got)))
	}
}
