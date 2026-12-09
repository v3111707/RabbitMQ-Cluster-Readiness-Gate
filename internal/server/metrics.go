package server

import (
	"log"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"cluster-readiness-gate/internal/checker"
	"cluster-readiness-gate/internal/config"
)

// MetricsPath is where the metrics server exposes the metrics.
const MetricsPath = "/metrics"

// rejectedMethodPath is the reason label of a request that passed the caller
// filter but asked for something other than GET on the readiness path.
const rejectedMethodPath = "method_path"

const (
	// metricsTimeout bounds every phase of a scrape. Gathering takes
	// milliseconds; the timeouts only stop an idle client holding a
	// connection. A silent connection also delays a graceful shutdown by this
	// long, so the value stays well under the shutdown timeout.
	metricsTimeout = 2 * time.Second
	// metricsMaxInFlight caps concurrent scrapes; the excess gets a 503. One
	// or two Prometheus replicas are the expected load.
	metricsMaxInFlight = 4
	// The connection caps keep a flood on this port from taking the memory and
	// the file descriptors the readiness port and the poller live on.
	metricsMaxConns        = 32
	metricsMaxConnsPerAddr = 8
)

// serverMetrics holds the instruments the readiness server updates. None of
// their labels carries a caller-controlled value: the port is reachable by
// anything that can route to the pod, and a label taken from a request would
// let any caller grow the number of series without bound.
type serverMetrics struct {
	responses *prometheus.CounterVec
	rejected  *prometheus.CounterVec
	refused   *prometheus.CounterVec
	open      prometheus.Gauge
}

func newServerMetrics() *serverMetrics {
	m := &serverMetrics{
		responses: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rmq_gate_responses_total",
			Help: "Readiness responses sent to allowed callers, by status code and the reason for it.",
		}, []string{"code", "reason"}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rmq_gate_rejected_requests_total",
			Help: "Requests whose connection was dropped without a response, by the check they failed.",
		}, []string{"reason"}),
		refused: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rmq_gate_refused_connections_total",
			Help: "Connections closed on accept because a connection limit was full, by limit.",
		}, []string{"limit"}),
		open: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "rmq_gate_open_connections",
			Help: "Connections currently open on the readiness port.",
		}),
	}

	// Every label value is exported from the start, so that rate() and
	// increase() see the series before the first event of its kind. A gate
	// PowerDNS never asks thus shows a flat zero rather than no data.
	m.responses.WithLabelValues(strconv.Itoa(http.StatusOK), checker.ReasonReady)
	for _, reason := range []string{checker.ReasonNotReady, checker.ReasonStale, checker.ReasonNoResult} {
		m.responses.WithLabelValues(strconv.Itoa(http.StatusServiceUnavailable), reason)
	}
	for _, reason := range []string{rejectedUserAgent, rejectedAuthToken, rejectedMethodPath} {
		m.rejected.WithLabelValues(reason)
	}
	for _, limit := range []string{limitTotal, limitPerAddress} {
		m.refused.WithLabelValues(limit)
	}
	return m
}

// Describe implements prometheus.Collector.
func (s *Server) Describe(ch chan<- *prometheus.Desc) {
	s.metrics.responses.Describe(ch)
	s.metrics.rejected.Describe(ch)
	s.metrics.refused.Describe(ch)
	s.metrics.open.Describe(ch)
}

// Collect implements prometheus.Collector.
func (s *Server) Collect(ch chan<- prometheus.Metric) {
	s.metrics.responses.Collect(ch)
	s.metrics.rejected.Collect(ch)
	s.metrics.refused.Collect(ch)
	s.metrics.open.Collect(ch)
}

// Metrics is the metrics HTTP server. Its Serve caps connections like the
// readiness server does but leaves them unmuted; the embedded ListenAndServe
// would bypass the caps and must not be used.
type Metrics struct {
	*http.Server

	refused *rejectionLog
}

// NewMetrics builds the metrics HTTP server, bound to all interfaces on the
// metrics port. It serves what reg gathers on GET MetricsPath, and answers 405
// to another method and 404 anywhere else.
//
// The caller filter and the muted connections of the readiness port do not
// apply here: Prometheus has to be able to scrape it, and the endpoint only
// reads counters. Its exposure is bounded by the timeouts, the header cap, the
// in-flight limit and the connection caps instead.
func NewMetrics(cfg *config.Config, reg prometheus.Gatherer, logger *slog.Logger) *Metrics {
	errorLog := log.New(slogWriter{logger}, "", 0)

	mux := http.NewServeMux()
	mux.Handle("GET "+MetricsPath, promhttp.HandlerFor(reg, promhttp.HandlerOpts{
		ErrorLog:            errorLog,
		MaxRequestsInFlight: metricsMaxInFlight,
	}))

	return &Metrics{
		Server: &http.Server{
			Addr:              net.JoinHostPort("0.0.0.0", strconv.Itoa(cfg.MetricsPort)),
			Handler:           mux,
			ReadHeaderTimeout: metricsTimeout,
			ReadTimeout:       metricsTimeout,
			WriteTimeout:      metricsTimeout,
			MaxHeaderBytes:    maxHeaderBytes,
			ErrorLog:          errorLog,
		},
		refused: &rejectionLog{log: logger, every: rejectionInterval, now: time.Now},
	}
}

// Serve accepts connections on l within the connection caps.
func (m *Metrics) Serve(l net.Listener) error {
	return m.Server.Serve(newGuardedListener(l, metricsMaxConns, metricsMaxConnsPerAddr, false, m.refused, nil))
}
