// Package checker polls the RabbitMQ Management API in the background and
// retains the most recent readiness result.
package checker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"cluster-readiness-gate/internal/config"
)

// maxDrainedBody caps how much of a probe response body is read before it is
// closed. Reading a body to completion is what the net/http contract asks for
// before a keep-alive connection can be reused, and the health endpoint answers
// a few dozen bytes; the cap only stops a misconfigured CHECK_URL returning
// something huge from being read in full. The body itself is irrelevant: only
// the status code decides readiness.
const maxDrainedBody = 4 << 10

// Reasons Ready gives for its answer. The set is closed on purpose: the server
// turns the reason into a metric label.
const (
	// ReasonReady: the retained result is fresh and ready.
	ReasonReady = "ready"
	// ReasonNotReady: the retained result is fresh and not ready.
	ReasonNotReady = "not_ready"
	// ReasonStale: the retained result is older than the staleness window.
	ReasonStale = "stale"
	// ReasonNoResult: no probe has completed yet.
	ReasonNoResult = "no_result"
)

// Checker owns the polling goroutine and the readiness result it retains.
// Ready is safe for concurrent use by HTTP handlers.
type Checker struct {
	url              string
	interval         time.Duration
	timeout          time.Duration
	staleAfter       time.Duration
	failureThreshold int
	client           *http.Client
	log              *slog.Logger
	now              func() time.Time

	mu        sync.Mutex
	hasResult bool
	ready     bool
	checkedAt time.Time
	// stale records whether the previous Ready call found the result stale,
	// so that a stale episode is announced once rather than per request.
	stale bool
	// failures counts the failed probes in a row that a ready gate has
	// tolerated so far, always below failureThreshold.
	failures int
	// streak counts the failed probes in a row whatever the state of the gate;
	// only a successful probe resets it. Unlike failures it keeps counting once
	// the gate has turned not ready, so it tells how long RabbitMQ has been
	// failing, not how close the gate is to giving up.
	streak int

	metrics *metrics
}

// New builds a Checker.
func New(cfg *config.Config, log *slog.Logger) *Checker {
	return &Checker{
		url:              cfg.CheckURL,
		interval:         cfg.CheckInterval,
		timeout:          cfg.CheckTimeout,
		staleAfter:       cfg.StaleAfter,
		failureThreshold: cfg.FailureThreshold,
		client: &http.Client{
			// A redirect is a non-200 answer like any other: not ready. Following
			// it would let whatever Location names decide readiness instead of
			// the configured endpoint.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				MaxIdleConns:        2,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		log:     log,
		now:     time.Now,
		metrics: newMetrics(),
	}
}

// Ready reports the retained result and the reason for it, one of the Reason
// constants. It performs no I/O, so the HTTP path never reaches RabbitMQ. A
// result older than the configured staleness window counts as not ready, which
// protects against a stalled polling goroutine.
//
// Every request answered "not ready" for want of a fresh result is traced at
// DEBUG. Only the start and the end of a stale episode reach WARN and INFO, so
// a caller that keeps asking cannot grow the log at the default level.
func (c *Checker) Ready() (ready bool, reason string) {
	c.mu.Lock()
	s := c.snapshotLocked()
	wasStale := c.stale
	c.stale = s.reason == ReasonStale
	c.mu.Unlock()

	switch {
	case s.reason == ReasonNoResult:
		// Normal for the first CHECK_TIMEOUT after start-up at most.
		c.log.Debug("not ready: no probe has completed yet",
			slog.String("check_url", c.url))
	case s.reason == ReasonStale:
		level := slog.LevelDebug
		if !wasStale {
			level = slog.LevelWarn
		}
		c.log.LogAttrs(context.Background(), level, "not ready: retained result is stale",
			slog.String("age", s.age.String()),
			slog.String("stale_after", c.staleAfter.String()),
			slog.Bool("retained_result", s.retained),
			slog.String("check_url", c.url),
		)
	case wasStale:
		c.log.Info("retained result is fresh again",
			slog.String("age", s.age.String()),
			slog.String("check_url", c.url),
		)
	}
	return s.ready, s.reason
}

// snapshot is the state of the gate as seen at one instant.
type snapshot struct {
	// ready and reason are the answer a request gets at this instant.
	ready  bool
	reason string
	// retained is the stored probe outcome, staleness aside.
	retained  bool
	hasResult bool
	checkedAt time.Time
	age       time.Duration
	streak    int
}

// snapshotLocked reads the state of the gate without changing it, so that a
// metrics scrape can look at it without starting or ending a stale episode.
// c.mu must be held.
func (c *Checker) snapshotLocked() snapshot {
	s := snapshot{
		retained:  c.ready,
		hasResult: c.hasResult,
		checkedAt: c.checkedAt,
		age:       c.now().Sub(c.checkedAt),
		streak:    c.streak,
	}
	switch {
	case !c.hasResult:
		s.reason = ReasonNoResult
	case s.age > c.staleAfter:
		s.reason = ReasonStale
	case c.ready:
		s.ready, s.reason = true, ReasonReady
	default:
		s.reason = ReasonNotReady
	}
	return s
}

// Run probes RabbitMQ until ctx is cancelled. The first probe runs
// immediately; subsequent probes start once the previous one has finished, so
// probes never overlap even when the timeout exceeds the interval.
func (c *Checker) Run(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		result := c.probe(ctx)
		if ctx.Err() != nil {
			// The probe was cut short by shutdown, not by RabbitMQ: it is
			// neither retained nor counted.
			return
		}
		c.complete(result)

		timer.Reset(c.interval)
	}
}

// probeResult is the outcome of one probe.
type probeResult struct {
	ready bool
	// result classifies the outcome for rmq_gate_probes_total.
	result string
	// reason describes the outcome for the log.
	reason   string
	duration time.Duration
}

func (c *Checker) probe(ctx context.Context) (r probeResult) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	// A probe that hangs logs its start and never its outcome, which is what
	// makes the pair worth emitting.
	started := c.now()
	c.log.Debug("probe started",
		slog.String("check_url", c.url),
		slog.String("timeout", c.timeout.String()),
	)
	defer func() {
		r.duration = c.now().Sub(started)
		c.log.Debug("probe finished",
			slog.Bool("ready", r.ready),
			slog.String("reason", r.reason),
			slog.String("duration", r.duration.String()),
			slog.String("check_url", c.url),
		)
	}()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return probeResult{result: resultError, reason: "request build failed: " + err.Error()}
	}

	resp, err := c.client.Do(req)
	if err != nil {
		return probeResult{result: failureResult(err), reason: "request failed: " + err.Error()}
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainedBody))

	if resp.StatusCode != http.StatusOK {
		return probeResult{result: resultBadStatus, reason: "unexpected status " + resp.Status}
	}
	return probeResult{ready: true, result: resultOK, reason: "status 200"}
}

// failureResult classifies a failed request. A timeout, whether the deadline
// of the probe or one of the transport's own, is told apart from every other
// error, because it calls for a different fix: CHECK_TIMEOUT rather than the
// URL or the network.
func failureResult(err error) string {
	var netErr net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout()) {
		return resultTimeout
	}
	return resultError
}

// complete counts a probe that ran to completion and retains its outcome.
func (c *Checker) complete(r probeResult) {
	c.metrics.probes.WithLabelValues(r.result).Inc()
	c.metrics.probeDuration.Observe(r.duration.Seconds())
	c.store(r.ready, r.reason)
}

// store retains the outcome of a completed probe. A ready gate turns not ready
// only once failureThreshold probes in a row have failed; a failure before
// that is logged and tolerated. Success, and a failure while the gate is not
// ready, stale or before the first result, take effect at once.
func (c *Checker) store(ready bool, reason string) {
	c.mu.Lock()
	previous, known := c.ready, c.hasResult
	// A stale result already answers 503: there is no ready gate left to hold.
	// Tolerating the failure would refresh the timestamp and turn the gate
	// back to 200 on the strength of a failed probe.
	stale := known && c.now().Sub(c.checkedAt) > c.staleAfter
	tolerated, recovered, streak := 0, 0, 0
	if ready {
		streak, c.streak = c.streak, 0
	} else {
		c.streak++
	}
	switch {
	case ready:
		recovered, c.failures = c.failures, 0
	case known && previous && !stale:
		c.failures++
		if c.failures < c.failureThreshold {
			ready, tolerated = true, c.failures
		} else {
			c.failures = 0
		}
	default:
		c.failures = 0
	}
	c.ready, c.hasResult, c.checkedAt = ready, true, c.now()
	c.mu.Unlock()

	if streak > 0 {
		c.metrics.streakLength.Observe(float64(streak))
	}

	switch {
	case tolerated > 0:
		c.metrics.tolerated.Inc()
		c.log.Warn("probe failed, still ready",
			slog.Int("failures", tolerated),
			slog.Int("failure_threshold", c.failureThreshold),
			slog.String("reason", reason),
			slog.String("check_url", c.url),
		)
		return
	case recovered > 0:
		c.log.Info("probe succeeded again",
			slog.Int("failures", recovered),
			slog.String("check_url", c.url),
		)
	}

	if known && previous == ready {
		return
	}
	c.metrics.transitions.WithLabelValues(stateLabel(ready)).Inc()
	c.log.Info("readiness changed",
		slog.String("from", stateName(previous, known)),
		slog.String("to", stateName(ready, true)),
		slog.String("reason", reason),
		slog.String("check_url", c.url),
	)
}

func stateName(ready, known bool) string {
	switch {
	case !known:
		return "unknown"
	case ready:
		return "ready"
	default:
		return "not ready"
	}
}
