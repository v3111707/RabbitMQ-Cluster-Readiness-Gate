// Package server exposes the readiness endpoint consumed by PowerDNS.
package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"log"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"cluster-readiness-gate/internal/config"
)

// userAgentPrefix is the prefix an allowed caller must present, matched
// case-insensitively.
const userAgentPrefix = "powerdns"

// authHeader carries the token when RMQ_GATE_AUTH_TOKEN is set.
const authHeader = "Auth"

// Checks of the caller filter, as named in the log and in the reason label of
// rmq_gate_rejected_requests_total.
const (
	rejectedUserAgent = "user_agent"
	rejectedAuthToken = "auth_token"
)

const (
	// PowerDNS sends its whole request at once and gives up after 2s by
	// default, so a legitimate exchange takes milliseconds. The timeouts bound
	// how long a silent connection can hold one of the slots below.
	readHeaderTimeout = 2 * time.Second
	readTimeout       = 2 * time.Second
	writeTimeout      = 2 * time.Second
	// maxHeaderBytes replaces net/http's 1 MB default. The endpoint is
	// unauthenticated and reachable by anything that can route to the pod, so
	// the headers it is willing to buffer bound the cost of a hostile request.
	maxHeaderBytes = 8 << 10

	// PowerDNS opens one short connection per health check, so these caps are
	// far above legitimate load. They bound how many connections a flood can
	// make the sidecar hold, and how many of them a single address can take.
	maxConns        = 256
	maxConnsPerAddr = 16
)

// maxLoggedValue caps how much of a caller-controlled string reaches the log.
const maxLoggedValue = 256

// rejectionInterval is the shortest gap between two rejected-caller WARN lines,
// and between two refused-connection ones.
const rejectionInterval = time.Second

// Gate reports the retained RabbitMQ readiness result and the reason for it.
// The reason becomes a metric label, so a Gate must draw it from a small fixed
// set.
type Gate interface {
	Ready() (ready bool, reason string)
}

// Server is the readiness HTTP server. Its Serve wraps the listener so that
// connections are capped and every accepted one stays mute until the handler
// accepts a request on it; the embedded ListenAndServe would bypass that and
// must not be used.
type Server struct {
	*http.Server

	maxConns        int
	maxConnsPerAddr int
	refused         *rejectionLog
	metrics         *serverMetrics
}

// New builds the readiness HTTP server bound to all interfaces.
func New(cfg *config.Config, gate Gate, logger *slog.Logger) *Server {
	m := newServerMetrics()
	h := &handler{
		path:     cfg.Path,
		gate:     gate,
		log:      logger,
		rejected: &rejectionLog{log: logger, every: rejectionInterval, now: time.Now},
		metrics:  m,
	}
	if cfg.AuthToken != "" {
		// Only the digest is kept: the handler never needs the token itself.
		digest := sha256.Sum256([]byte(cfg.AuthToken))
		h.token = &digest
	}

	srv := &http.Server{
		Addr:              net.JoinHostPort("0.0.0.0", strconv.Itoa(cfg.Port)),
		Handler:           h,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		ErrorLog:          log.New(slogWriter{logger}, "", 0),
		// net/http answers "OPTIONS *" with 200 by itself, without consulting
		// the handler. Disabling that sends it through the caller filter too.
		DisableGeneralOptionsHandler: true,
		ConnContext:                  withConn,
	}
	// One request per connection: a connection is unmuted for exactly the
	// response the handler decided to send, and none is left idling afterwards.
	srv.SetKeepAlivesEnabled(false)
	return &Server{
		Server:          srv,
		maxConns:        maxConns,
		maxConnsPerAddr: maxConnsPerAddr,
		refused:         &rejectionLog{log: logger, every: rejectionInterval, now: time.Now},
		metrics:         m,
	}
}

// Serve accepts connections on l within the connection limits, each of them
// muted until its request is accepted.
func (s *Server) Serve(l net.Listener) error {
	return s.Server.Serve(newGuardedListener(l, s.maxConns, s.maxConnsPerAddr, true, s.refused, s.metrics))
}

// handler serves every request the listener accepts, on any path. A
// ServeMux is deliberately not used: an unknown path must have its connection
// dropped like any other unwanted caller, not answered with 404.
type handler struct {
	path     string
	gate     Gate
	log      *slog.Logger
	rejected *rejectionLog
	// token is the SHA-256 digest of the configured token, or nil when no
	// token is required.
	token   *[sha256.Size]byte
	metrics *serverMetrics
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	userAgent := r.Header.Get("User-Agent")
	if reason := h.refusal(userAgent, r); reason != "" {
		// Counted before the rate limit: the metric carries the true volume
		// the log can only summarise.
		h.metrics.rejected.WithLabelValues(reason).Inc()
		if suppressed, ok := h.rejected.take(); ok {
			attrs := []slog.Attr{
				slog.String("reason", reason),
				slog.String("user_agent", truncate(userAgent, maxLoggedValue)),
				slog.String("remote_addr", r.RemoteAddr),
				slog.String("method", r.Method),
				slog.String("path", truncate(r.URL.Path, maxLoggedValue)),
			}
			if suppressed > 0 {
				attrs = append(attrs, slog.Int("suppressed", suppressed))
			}
			h.log.LogAttrs(r.Context(), slog.LevelWarn, "rejected caller", attrs...)
		}
		// Closes the connection without writing any HTTP response data.
		panic(http.ErrAbortHandler)
	}

	if r.Method != http.MethodGet || r.URL.Path != h.path {
		h.metrics.rejected.WithLabelValues(rejectedMethodPath).Inc()
		h.log.Debug("rejected request",
			slog.String("user_agent", truncate(userAgent, maxLoggedValue)),
			slog.String("remote_addr", r.RemoteAddr),
			slog.String("method", r.Method),
			slog.String("path", truncate(r.URL.Path, maxLoggedValue)),
		)
		panic(http.ErrAbortHandler)
	}

	ready, reason := h.gate.Ready()
	status := http.StatusServiceUnavailable
	if ready {
		status = http.StatusOK
	}
	h.metrics.responses.WithLabelValues(strconv.Itoa(status), reason).Inc()

	h.log.Debug("served readiness",
		slog.Bool("ready", ready),
		slog.Int("status", status),
		slog.String("user_agent", truncate(userAgent, maxLoggedValue)),
		slog.String("remote_addr", r.RemoteAddr),
	)
	unmute(r)
	w.WriteHeader(status)
}

// refusal names the check of the caller filter that r fails, or returns "" to
// let r through. The presented token is never logged, so neither is the reason
// it failed beyond the name of the check.
func (h *handler) refusal(userAgent string, r *http.Request) string {
	switch {
	case !allowedCaller(userAgent):
		return rejectedUserAgent
	case !h.authorized(r.Header.Get(authHeader)):
		return rejectedAuthToken
	}
	return ""
}

// authorized reports whether the Auth header value is the configured token.
// Both sides are compared as SHA-256 digests, so the comparison takes the same
// time whatever the length or content of the presented value.
func (h *handler) authorized(presented string) bool {
	if h.token == nil {
		return true
	}
	digest := sha256.Sum256([]byte(presented))
	return subtle.ConstantTimeCompare(digest[:], h.token[:]) == 1
}

// allowedCaller reports whether the User-Agent identifies PowerDNS. Only the
// prefix is examined: lower-casing the whole header would allocate a copy of a
// value the caller controls the length of, on every single request.
func allowedCaller(userAgent string) bool {
	return len(userAgent) >= len(userAgentPrefix) &&
		strings.EqualFold(userAgent[:len(userAgentPrefix)], userAgentPrefix)
}

// truncate bounds a caller-controlled string before it reaches the log, so that
// one request cannot write an arbitrarily long line.
func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	// Back off to a rune boundary so the log never carries a split character.
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max] + "...(truncated)"
}

// rejectionLog rate-limits the rejected-caller WARN. Logging every rejection
// would let any reachable scanner drive unbounded log volume, so lines are
// spaced out and each one reports how many it stands for.
type rejectionLog struct {
	log   *slog.Logger
	every time.Duration
	now   func() time.Time

	mu         sync.Mutex
	lastAt     time.Time
	logged     bool
	suppressed int
}

// take reports whether this rejection should be logged now, along with the
// number of rejections suppressed since the last logged one.
func (l *rejectionLog) take() (suppressed int, ok bool) {
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.logged && now.Sub(l.lastAt) < l.every {
		l.suppressed++
		return 0, false
	}
	suppressed, l.suppressed = l.suppressed, 0
	l.lastAt, l.logged = now, true
	return suppressed, true
}

// slogWriter routes net/http's internal error log into the structured logger
// so that every line the process emits is JSON.
type slogWriter struct {
	log *slog.Logger
}

func (w slogWriter) Write(p []byte) (int, error) {
	w.log.Error("http server", slog.String("message", strings.TrimRight(string(p), "\n")))
	return len(p), nil
}
