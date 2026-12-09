package checker

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Probe results: the values of the result label of rmq_gate_probes_total.
const (
	resultOK        = "ok"
	resultBadStatus = "bad_status"
	resultTimeout   = "timeout"
	resultError     = "error"
)

// metrics holds the instruments the poller updates as probes complete. The
// gauges are not among them: Collect derives those from the retained state at
// scrape time, so that rmq_gate_ready turns 0 once the result goes stale even
// when the poller never stores another one.
type metrics struct {
	probes        *prometheus.CounterVec
	probeDuration prometheus.Histogram
	transitions   *prometheus.CounterVec
	tolerated     prometheus.Counter
	streakLength  prometheus.Histogram

	ready            *prometheus.Desc
	lastProbe        *prometheus.Desc
	streak           *prometheus.Desc
	failureThreshold *prometheus.Desc
}

func newMetrics() *metrics {
	m := &metrics{
		probes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rmq_gate_probes_total",
			Help: "Completed probes of the RabbitMQ health check, by result.",
		}, []string{"result"}),
		probeDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "rmq_gate_probe_duration_seconds",
			Help:    "Duration of completed probes of the RabbitMQ health check.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2, 3, 5, 10},
		}),
		transitions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "rmq_gate_transitions_total",
			Help: "Changes of the retained probe result, by the state entered.",
		}, []string{"to"}),
		tolerated: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "rmq_gate_tolerated_failures_total",
			Help: "Failed probes that left a ready gate ready because the failure threshold was not reached.",
		}),
		streakLength: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "rmq_gate_failure_streak_length",
			Help:    "Failed probes in a row, observed when a successful probe ends the run.",
			Buckets: []float64{1, 2, 3, 5, 10, 20, 50, 100},
		}),

		ready: prometheus.NewDesc("rmq_gate_ready",
			"Whether the gate answers 200 (1) or 503 (0) right now, a stale result counting as not ready.",
			nil, nil),
		lastProbe: prometheus.NewDesc("rmq_gate_last_probe_timestamp_seconds",
			"Unix time of the last completed probe, 0 before the first one.",
			nil, nil),
		streak: prometheus.NewDesc("rmq_gate_consecutive_failures",
			"Failed probes in a row, reset only by a successful probe.",
			nil, nil),
		failureThreshold: prometheus.NewDesc("rmq_gate_failure_threshold",
			"Failed probes in a row before a ready gate turns not ready.",
			nil, nil),
	}

	// Every label value is exported from the start, so that rate() and
	// increase() see the series before the first event of its kind.
	for _, result := range []string{resultOK, resultBadStatus, resultTimeout, resultError} {
		m.probes.WithLabelValues(result)
	}
	for _, ready := range []bool{true, false} {
		m.transitions.WithLabelValues(stateLabel(ready))
	}
	return m
}

// stateLabel names a retained probe result in the to label of
// rmq_gate_transitions_total.
func stateLabel(ready bool) string {
	if ready {
		return ReasonReady
	}
	return ReasonNotReady
}

// Describe implements prometheus.Collector.
func (c *Checker) Describe(ch chan<- *prometheus.Desc) {
	m := c.metrics
	ch <- m.ready
	ch <- m.lastProbe
	ch <- m.streak
	ch <- m.failureThreshold
	m.probes.Describe(ch)
	m.probeDuration.Describe(ch)
	m.transitions.Describe(ch)
	m.tolerated.Describe(ch)
	m.streakLength.Describe(ch)
}

// Collect implements prometheus.Collector. The gauges come from a single
// snapshot, so they agree with each other, and taking it changes nothing:
// a scrape neither starts nor ends a stale episode.
func (c *Checker) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	s := c.snapshotLocked()
	c.mu.Unlock()

	lastProbe := 0.0
	if s.hasResult {
		lastProbe = float64(s.checkedAt.UnixNano()) / 1e9
	}

	m := c.metrics
	ch <- prometheus.MustNewConstMetric(m.ready, prometheus.GaugeValue, boolValue(s.ready))
	ch <- prometheus.MustNewConstMetric(m.lastProbe, prometheus.GaugeValue, lastProbe)
	ch <- prometheus.MustNewConstMetric(m.streak, prometheus.GaugeValue, float64(s.streak))
	ch <- prometheus.MustNewConstMetric(m.failureThreshold, prometheus.GaugeValue, float64(c.failureThreshold))
	m.probes.Collect(ch)
	m.probeDuration.Collect(ch)
	m.transitions.Collect(ch)
	m.tolerated.Collect(ch)
	m.streakLength.Collect(ch)
}

func boolValue(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
