package server

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"cluster-readiness-gate/internal/checker"
	"cluster-readiness-gate/internal/config"
	"cluster-readiness-gate/internal/logtest"
)

const powerDNSUserAgent = "PowerDNS Authoritative Server/4.9.0"

func TestServesRetainedResultToPowerDNS(t *testing.T) {
	tests := []struct {
		name       string
		userAgent  string
		ready      bool
		wantStatus int
	}{
		{"ready", powerDNSUserAgent, true, http.StatusOK},
		{"not ready", powerDNSUserAgent, false, http.StatusServiceUnavailable},
		{"lower case user agent", "powerdns-lua/1.0", true, http.StatusOK},
		{"bare product name", "PowerDNS", true, http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gate := &stubGate{ready: tt.ready}
			ts, client := newTestServer(t, gate)

			resp, err := client.Do(request(t, http.MethodGet, ts.URL+"/ready-to-serve", tt.userAgent))
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()

			if resp.StatusCode != tt.wantStatus {
				t.Errorf("status = %d, want %d", resp.StatusCode, tt.wantStatus)
			}
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatalf("read body: %v", err)
			}
			if len(body) != 0 {
				t.Errorf("body = %q, want empty", body)
			}
			if got := gate.calls(); got != 1 {
				t.Errorf("gate consulted %d times, want 1", got)
			}
		})
	}
}

func TestAbortsUnwantedRequests(t *testing.T) {
	tests := []struct {
		name      string
		method    string
		path      string
		userAgent string
	}{
		{"absent user agent", http.MethodGet, "/ready-to-serve", ""},
		{"curl", http.MethodGet, "/ready-to-serve", "curl/8.7.1"},
		{"kubelet probe", http.MethodGet, "/ready-to-serve", "kube-probe/1.29"},
		{"user agent only contains the prefix", http.MethodGet, "/ready-to-serve", "scanner (PowerDNS)"},
		{"unknown path", http.MethodGet, "/", powerDNSUserAgent},
		{"path prefix only", http.MethodGet, "/ready-to-serve/extra", powerDNSUserAgent},
		{"wrong method", http.MethodPost, "/ready-to-serve", powerDNSUserAgent},
		{"head request", http.MethodHead, "/ready-to-serve", powerDNSUserAgent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gate := &stubGate{ready: true}
			ts, client := newTestServer(t, gate)

			resp, err := client.Do(request(t, tt.method, ts.URL+tt.path, tt.userAgent))
			if err == nil {
				defer resp.Body.Close()
				t.Fatalf("got status %d, want the connection to be aborted without a response", resp.StatusCode)
			}
			if gate.calls() != 0 {
				t.Errorf("gate consulted %d times, want 0", gate.calls())
			}
		})
	}
}

// TestOptionsAsteriskReachesTheCallerFilter needs the configured http.Server:
// httptest.NewServer would supply its own and answer "OPTIONS *" itself.
func TestOptionsAsteriskReachesTheCallerFilter(t *testing.T) {
	logs := logtest.New()
	gate := &stubGate{ready: true}
	addr := startServer(t, New(&config.Config{Path: "/ready-to-serve"}, gate, logs.Logger()))

	if got := exchange(t, addr, "OPTIONS * HTTP/1.1\r\nHost: gate\r\nUser-Agent: curl/8.7.1\r\n\r\n"); len(got) != 0 {
		t.Errorf("response = %q, want the connection closed without one", got)
	}
	if got := logs.Messages(slog.LevelWarn); len(got) != 1 || got[0] != "rejected caller" {
		t.Errorf("WARN records = %v, want the request logged as a rejected caller", got)
	}
	if gate.calls() != 0 {
		t.Errorf("gate consulted %d times, want 0", gate.calls())
	}
}

func TestNewBindsAllInterfaces(t *testing.T) {
	srv := New(&config.Config{Port: 9090, Path: "/ready-to-serve"}, &stubGate{}, slog.New(slog.DiscardHandler))

	if srv.Addr != "0.0.0.0:9090" {
		t.Errorf("Addr = %q, want 0.0.0.0:9090", srv.Addr)
	}
	if srv.ReadHeaderTimeout == 0 {
		t.Error("ReadHeaderTimeout is unset, want a non-zero timeout")
	}
}

func newTestServer(t *testing.T, gate Gate) (*httptest.Server, *http.Client) {
	t.Helper()

	cfg := &config.Config{Port: 0, Path: "/ready-to-serve"}
	srv := New(cfg, gate, slog.New(slog.DiscardHandler))

	ts := httptest.NewServer(srv.Handler)
	t.Cleanup(ts.Close)

	// A fresh connection per request keeps an aborted connection from being
	// silently retried by the transport.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	return ts, client
}

// startServer runs srv on a loopback listener for the duration of the test and
// returns its address. Unlike httptest.NewServer it keeps every setting of srv.
func startServer(t *testing.T, srv *Server) string {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(listener) }()
	t.Cleanup(func() { _ = srv.Close() })
	return listener.Addr().String()
}

// exchange writes raw to a fresh connection and returns everything the server
// sends back before closing it. A server that keeps the connection open fails
// the test.
func exchange(t *testing.T, addr, raw string) []byte {
	t.Helper()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	// The server may hang up before it has read everything, so a failed write
	// is not an error here: what matters is what comes back.
	_, _ = io.WriteString(conn, raw)
	got, err := io.ReadAll(conn)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("connection still open after %q, want the server to close it", firstLine(raw))
	}
	return got
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\r\n")
	return line
}

func request(t *testing.T, method, url, userAgent string) *http.Request {
	t.Helper()

	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if userAgent == "" {
		req.Header["User-Agent"] = nil
	} else {
		req.Header.Set("User-Agent", userAgent)
	}
	return req
}

type stubGate struct {
	mu    sync.Mutex
	ready bool
	// reason overrides the reason derived from ready.
	reason  string
	queries int
}

func (g *stubGate) Ready() (bool, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.queries++
	if g.reason != "" {
		return g.ready, g.reason
	}
	if g.ready {
		return true, checker.ReasonReady
	}
	return false, checker.ReasonNotReady
}

func (g *stubGate) calls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.queries
}

func TestServerErrorsReachTheStructuredLog(t *testing.T) {
	logs := logtest.New()
	srv := New(&config.Config{Port: 9090, Path: "/ready-to-serve"}, &stubGate{}, logs.Logger())

	if srv.ErrorLog == nil {
		t.Fatal("ErrorLog is nil, want net/http errors routed into slog")
	}
	srv.ErrorLog.Print("http: TLS handshake error from 10.0.0.1:1234\n")

	records := logs.At(slog.LevelError)
	if len(records) != 1 {
		t.Fatalf("ERROR records = %d, want 1", len(records))
	}

	var message string
	records[0].Attrs(func(a slog.Attr) bool {
		if a.Key == "message" {
			message = a.Value.String()
		}
		return true
	})
	if message != "http: TLS handshake error from 10.0.0.1:1234" {
		t.Errorf("logged message = %q, want the server line without its trailing newline", message)
	}
}

func TestServedRequestsAreTracedAtDebug(t *testing.T) {
	logs := logtest.New()
	srv := New(&config.Config{Port: 9090, Path: "/ready-to-serve"}, &stubGate{ready: true}, logs.Logger())

	ts := httptest.NewServer(srv.Handler)
	defer ts.Close()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

	resp, err := client.Do(request(t, http.MethodGet, ts.URL+"/ready-to-serve", powerDNSUserAgent))
	if err != nil {
		t.Fatalf("request failed: %v", err)
	}
	defer resp.Body.Close()

	records := logs.At(slog.LevelDebug)
	if len(records) != 1 || records[0].Message != "served readiness" {
		t.Fatalf("DEBUG records = %v, want one \"served readiness\" line", records)
	}

	want := map[string]any{"ready": true, "status": int64(http.StatusOK), "user_agent": powerDNSUserAgent}
	for key, expected := range want {
		if got := logtest.AttrValue(records[0], key).Any(); got != expected {
			t.Errorf("served readiness: %s = %v, want %v", key, got, expected)
		}
	}
}

// nopResponseWriter lets a test drive the handler directly, without the
// allocations an httptest recorder or a real connection would add.
type nopResponseWriter struct{ header http.Header }

func (w nopResponseWriter) Header() http.Header         { return w.header }
func (w nopResponseWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w nopResponseWriter) WriteHeader(int)             {}

// serve drives the handler directly, absorbing the panic it uses to abort an
// unwanted connection.
func serve(h *handler, r *http.Request) {
	defer func() { _ = recover() }()
	h.ServeHTTP(nopResponseWriter{header: http.Header{}}, r)
}

func newHandler(t *testing.T, gate Gate, logs *logtest.Capturing) *handler {
	t.Helper()

	srv := New(&config.Config{Port: 0, Path: "/ready-to-serve"}, gate, logs.Logger())
	h, ok := srv.Handler.(*handler)
	if !ok {
		t.Fatalf("Handler is %T, want *handler", srv.Handler)
	}
	return h
}

// TestRequestsNetHTTPWouldAnswerGetNoResponse covers requests net/http rejects
// before any handler runs. Every one carries the PowerDNS User-Agent, so only
// the muted connection stands between them and an HTTP error response.
func TestRequestsNetHTTPWouldAnswerGetNoResponse(t *testing.T) {
	const headers = "Host: gate\r\nUser-Agent: " + powerDNSUserAgent + "\r\n"
	tests := []struct {
		name    string
		request string
	}{
		{"malformed request line", "GARBAGE\r\n\r\n"},
		{"missing Host header", "GET /ready-to-serve HTTP/1.1\r\nUser-Agent: " + powerDNSUserAgent + "\r\n\r\n"},
		{"headers past the limit", "GET /ready-to-serve HTTP/1.1\r\n" + headers + "X-Filler: " + strings.Repeat("a", 2*maxHeaderBytes) + "\r\n\r\n"},
		{"unknown Expect", "GET /ready-to-serve HTTP/1.1\r\n" + headers + "Expect: bogus\r\n\r\n"},
		{"unsupported protocol version", "GET /ready-to-serve HTTP/3.0\r\n" + headers + "\r\n"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := logtest.New()
			gate := &stubGate{ready: true}
			srv := New(&config.Config{Path: "/ready-to-serve"}, gate, logs.Logger())
			if srv.MaxHeaderBytes != maxHeaderBytes {
				t.Fatalf("MaxHeaderBytes = %d, want %d", srv.MaxHeaderBytes, maxHeaderBytes)
			}
			addr := startServer(t, srv)

			if got := exchange(t, addr, tt.request); len(got) != 0 {
				t.Errorf("response = %q, want the connection closed without one", got)
			}
			if gate.calls() != 0 {
				t.Errorf("gate consulted %d times, want 0: the request never reached the handler", gate.calls())
			}
			if got := logs.Messages(slog.LevelError); len(got) != 0 {
				t.Errorf("ERROR records = %v, want a muted write to stay out of the log", got)
			}
		})
	}
}

// TestAcceptedRequestIsAnsweredAndClosed is the counterpart of the test above:
// the handler unmutes the connection for the response it decided to send, and
// with keep-alive off the server then closes it.
func TestAcceptedRequestIsAnsweredAndClosed(t *testing.T) {
	addr := startServer(t, New(&config.Config{Path: "/ready-to-serve"}, &stubGate{ready: true}, slog.New(slog.DiscardHandler)))

	got := exchange(t, addr, "GET /ready-to-serve HTTP/1.1\r\nHost: gate\r\nUser-Agent: "+powerDNSUserAgent+"\r\n\r\n")
	if !strings.HasPrefix(string(got), "HTTP/1.1 200 ") {
		t.Fatalf("response = %q, want 200", got)
	}
	if !strings.Contains(string(got), "Connection: close\r\n") {
		t.Errorf("response = %q, want Connection: close", got)
	}
}

func TestRejectedCallerWarningIsRateLimited(t *testing.T) {
	logs := logtest.New()
	h := newHandler(t, &stubGate{}, logs)

	now := time.Now()
	h.rejected.now = func() time.Time { return now }

	req := request(t, http.MethodGet, "http://gate.invalid/ready-to-serve", "curl/8.7.1")
	for range 100 {
		serve(h, req)
	}

	warnings := logs.At(slog.LevelWarn)
	if len(warnings) != 1 {
		t.Fatalf("100 rejections produced %d WARN lines, want 1: a scanner must not be able to flood the log", len(warnings))
	}
	if got := logtest.AttrValue(warnings[0], "suppressed"); !got.Equal(slog.Value{}) {
		t.Errorf("first line reports suppressed = %v, want the attribute to be absent", got)
	}

	// Once the window has passed the next rejection reports the backlog.
	now = now.Add(rejectionInterval)
	serve(h, req)

	warnings = logs.At(slog.LevelWarn)
	if len(warnings) != 2 {
		t.Fatalf("WARN lines = %d after the window elapsed, want 2", len(warnings))
	}
	if got := logtest.AttrValue(warnings[1], "suppressed").Any(); got != int64(99) {
		t.Errorf("suppressed = %v, want 99: the dropped lines must still be accounted for", got)
	}
}

func TestLoggedUserAgentIsTruncated(t *testing.T) {
	logs := logtest.New()
	h := newHandler(t, &stubGate{}, logs)

	userAgent := strings.Repeat("x", 4*maxLoggedValue)
	serve(h, request(t, http.MethodGet, "http://gate.invalid/ready-to-serve", userAgent))

	warnings := logs.At(slog.LevelWarn)
	if len(warnings) != 1 {
		t.Fatalf("WARN lines = %d, want 1", len(warnings))
	}

	logged := logtest.AttrValue(warnings[0], "user_agent").String()
	if len(logged) >= len(userAgent) {
		t.Errorf("logged user_agent is %d bytes for a %d byte header, want it truncated", len(logged), len(userAgent))
	}
	if !strings.HasSuffix(logged, "...(truncated)") {
		t.Errorf("logged user_agent = %q, want it marked as truncated", logged)
	}
}

func TestAuthToken(t *testing.T) {
	const token = "0123456789abcdef-token"
	tests := []struct {
		name       string
		auth       string
		wantServed bool
	}{
		{"correct token", token, true},
		{"no Auth header", "", false},
		{"wrong token", "0123456789abcdef-wrong", false},
		{"token prefix only", token[:len(token)-1], false},
		{"token with a suffix", token + "x", false},
		{"token behind a scheme", "Bearer " + token, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := logtest.New()
			gate := &stubGate{ready: true}
			srv := New(&config.Config{Path: "/ready-to-serve", AuthToken: token}, gate, logs.Logger())
			ts := httptest.NewServer(srv.Handler)
			t.Cleanup(ts.Close)
			client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

			req := request(t, http.MethodGet, ts.URL+"/ready-to-serve", powerDNSUserAgent)
			if tt.auth != "" {
				req.Header.Set("Auth", tt.auth)
			}
			resp, err := client.Do(req)

			if !tt.wantServed {
				if err == nil {
					resp.Body.Close()
					t.Fatalf("got status %d, want the connection aborted", resp.StatusCode)
				}
				warnings := logs.At(slog.LevelWarn)
				if len(warnings) != 1 {
					t.Fatalf("WARN lines = %d, want 1", len(warnings))
				}
				if got := logtest.AttrValue(warnings[0], "reason").String(); got != "auth_token" {
					t.Errorf("reason = %q, want auth_token", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("request failed: %v", err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("status = %d, want 200", resp.StatusCode)
			}
		})
	}
}

func TestUserAgentIsCheckedBeforeTheToken(t *testing.T) {
	logs := logtest.New()
	h := newHandler(t, &stubGate{}, logs)
	digest := [32]byte{}
	h.token = &digest

	serve(h, request(t, http.MethodGet, "http://gate.invalid/ready-to-serve", "curl/8.7.1"))

	warnings := logs.At(slog.LevelWarn)
	if len(warnings) != 1 {
		t.Fatalf("WARN lines = %d, want 1", len(warnings))
	}
	if got := logtest.AttrValue(warnings[0], "reason").String(); got != "user_agent" {
		t.Errorf("reason = %q, want user_agent", got)
	}
}

func TestAllowedCaller(t *testing.T) {
	tests := []struct {
		userAgent string
		want      bool
	}{
		{"PowerDNS Authoritative Server/4.9.0", true},
		{"powerdns", true},
		{"POWERDNS/1", true},
		{"PowerDN", false},
		{"", false},
		{"scanner (PowerDNS)", false},
		{"curl/8.7.1", false},
		// A multi-byte rune straddling the compared prefix must not panic.
		{"powerdñs", false},
		{"üüüü", false},
	}

	for _, tt := range tests {
		if got := allowedCaller(tt.userAgent); got != tt.want {
			t.Errorf("allowedCaller(%q) = %v, want %v", tt.userAgent, got, tt.want)
		}
	}
}
