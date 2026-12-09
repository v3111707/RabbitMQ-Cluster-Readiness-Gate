package checker

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"cluster-readiness-gate/internal/logtest"
)

// TestConsecutiveFailuresOutlastTheThreshold walks the gate through the
// sequence fail, fail, fail, fail, succeed with a threshold of 3. The streak
// keeps counting after the gate has turned not ready, which is what tells it
// apart from the tolerated-failure count behind the threshold.
func TestConsecutiveFailuresOutlastTheThreshold(t *testing.T) {
	cfg := testConfig("http://localhost:15672/api")
	cfg.FailureThreshold = 3
	c := New(cfg, discardLogger())
	c.store(true, "status 200")

	for want := 1; want <= 4; want++ {
		c.store(false, "request failed")
		if got := scrapeValue(t, c, "rmq_gate_consecutive_failures"); got != float64(want) {
			t.Fatalf("after %d failed probe(s): rmq_gate_consecutive_failures = %v, want %d", want, got, want)
		}
	}
	if got := scrapeValue(t, c, "rmq_gate_ready"); got != 0 {
		t.Errorf("rmq_gate_ready = %v after 4 failures with a threshold of 3, want 0", got)
	}

	c.store(true, "status 200")
	if got := scrapeValue(t, c, "rmq_gate_consecutive_failures"); got != 0 {
		t.Errorf("rmq_gate_consecutive_failures = %v after a successful probe, want 0", got)
	}

	if got := testutil.ToFloat64(c.metrics.tolerated); got != 2 {
		t.Errorf("rmq_gate_tolerated_failures_total = %v, want 2", got)
	}
	if got := testutil.ToFloat64(c.metrics.transitions.WithLabelValues("not_ready")); got != 1 {
		t.Errorf(`rmq_gate_transitions_total{to="not_ready"} = %v, want 1`, got)
	}
	// Once from unknown at the first probe, once on the way back.
	if got := testutil.ToFloat64(c.metrics.transitions.WithLabelValues("ready")); got != 2 {
		t.Errorf(`rmq_gate_transitions_total{to="ready"} = %v, want 2`, got)
	}
	if count, sum := scrapeHistogram(t, c, "rmq_gate_failure_streak_length"); count != 1 || sum != 4 {
		t.Errorf("rmq_gate_failure_streak_length: count = %d, sum = %v; want a single run of 4", count, sum)
	}
}

func TestStreakIsObservedOnlyWhenASuccessEndsIt(t *testing.T) {
	c := New(testConfig("http://localhost:15672/api"), discardLogger())

	c.store(true, "status 200")
	c.store(true, "status 200")
	c.store(false, "request failed")
	if count, _ := scrapeHistogram(t, c, "rmq_gate_failure_streak_length"); count != 0 {
		t.Errorf("rmq_gate_failure_streak_length count = %d with no streak ended yet, want 0", count)
	}

	c.store(true, "status 200")
	if count, sum := scrapeHistogram(t, c, "rmq_gate_failure_streak_length"); count != 1 || sum != 1 {
		t.Errorf("rmq_gate_failure_streak_length: count = %d, sum = %v; want a single run of 1", count, sum)
	}
}

func TestProbesAreCountedByResult(t *testing.T) {
	refused := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	refusedURL := refused.URL
	refused.Close()

	tests := []struct {
		result  string
		handler http.HandlerFunc
	}{
		{resultOK, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }},
		{resultBadStatus, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }},
		{resultTimeout, func(w http.ResponseWriter, _ *http.Request) {
			// testConfig sets a 200ms timeout.
			time.Sleep(400 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}},
		{resultError, nil},
	}

	for _, tt := range tests {
		t.Run(tt.result, func(t *testing.T) {
			url := refusedURL
			if tt.handler != nil {
				upstream := httptest.NewServer(tt.handler)
				defer upstream.Close()
				url = upstream.URL
			}

			c := New(testConfig(url), discardLogger())
			c.complete(c.probe(context.Background()))

			for _, result := range []string{resultOK, resultBadStatus, resultTimeout, resultError} {
				want := 0.0
				if result == tt.result {
					want = 1
				}
				if got := testutil.ToFloat64(c.metrics.probes.WithLabelValues(result)); got != want {
					t.Errorf(`rmq_gate_probes_total{result=%q} = %v, want %v`, result, got, want)
				}
			}
			if count, _ := scrapeHistogram(t, c, "rmq_gate_probe_duration_seconds"); count != 1 {
				t.Errorf("rmq_gate_probe_duration_seconds count = %d, want 1", count)
			}
		})
	}
}

func TestProbeCutShortByShutdownIsNotCounted(t *testing.T) {
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer upstream.Close()
	defer close(release)

	cfg := testConfig(upstream.URL)
	cfg.CheckTimeout = time.Minute
	c := New(cfg, discardLogger())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		c.Run(ctx)
		close(done)
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	<-done

	for _, result := range []string{resultOK, resultBadStatus, resultTimeout, resultError} {
		if got := testutil.ToFloat64(c.metrics.probes.WithLabelValues(result)); got != 0 {
			t.Errorf(`rmq_gate_probes_total{result=%q} = %v after a probe cut short by shutdown, want 0`, result, got)
		}
	}
	if count, _ := scrapeHistogram(t, c, "rmq_gate_probe_duration_seconds"); count != 0 {
		t.Errorf("rmq_gate_probe_duration_seconds count = %d after a probe cut short by shutdown, want 0", count)
	}
}

// TestScrapeLeavesTheStaleEpisodeAlone makes sure a scrape reports staleness
// without logging it: the WARN that opens a stale episode belongs to the first
// request that finds the result stale, not to Prometheus.
func TestScrapeLeavesTheStaleEpisodeAlone(t *testing.T) {
	logs := logtest.New()
	cfg := testConfig("http://localhost:15672/api")
	cfg.StaleAfter = time.Second
	c := New(cfg, logs.Logger())

	now := time.Unix(1_700_000_000, 0)
	c.now = func() time.Time { return now }
	c.store(true, "status 200")
	if got := scrapeValue(t, c, "rmq_gate_ready"); got != 1 {
		t.Fatalf("rmq_gate_ready = %v for a fresh ready result, want 1", got)
	}

	now = now.Add(2 * time.Second)
	if got := scrapeValue(t, c, "rmq_gate_ready"); got != 0 {
		t.Errorf("rmq_gate_ready = %v for a stale result, want 0", got)
	}
	if got := logs.Messages(slog.LevelWarn); len(got) != 0 {
		t.Errorf("WARN records after a scrape = %v, want none", got)
	}

	if ready, reason := c.Ready(); ready || reason != ReasonStale {
		t.Errorf("Ready() = %v, %q; want false, %q", ready, reason, ReasonStale)
	}
	if got := logs.Messages(slog.LevelWarn); len(got) != 1 {
		t.Errorf("WARN records after the first stale request = %v, want the episode opened once", got)
	}
}

func TestReadyReasons(t *testing.T) {
	c := New(testConfig("http://localhost:15672/api"), discardLogger())
	now := time.Unix(1_700_000_000, 0)
	c.now = func() time.Time { return now }

	if _, reason := c.Ready(); reason != ReasonNoResult {
		t.Errorf("reason before the first probe = %q, want %q", reason, ReasonNoResult)
	}
	c.store(true, "status 200")
	if _, reason := c.Ready(); reason != ReasonReady {
		t.Errorf("reason for a fresh ready result = %q, want %q", reason, ReasonReady)
	}
	c.store(false, "request failed")
	if _, reason := c.Ready(); reason != ReasonNotReady {
		t.Errorf("reason for a fresh failed result = %q, want %q", reason, ReasonNotReady)
	}
	now = now.Add(2 * time.Minute)
	if _, reason := c.Ready(); reason != ReasonStale {
		t.Errorf("reason for a stale result = %q, want %q", reason, ReasonStale)
	}
}

func TestStateGauges(t *testing.T) {
	cfg := testConfig("http://localhost:15672/api")
	cfg.FailureThreshold = 4
	c := New(cfg, discardLogger())
	now := time.Unix(1_700_000_000, 500_000_000)
	c.now = func() time.Time { return now }

	if got := scrapeValue(t, c, "rmq_gate_last_probe_timestamp_seconds"); got != 0 {
		t.Errorf("rmq_gate_last_probe_timestamp_seconds = %v before the first probe, want 0", got)
	}
	if got := scrapeValue(t, c, "rmq_gate_ready"); got != 0 {
		t.Errorf("rmq_gate_ready = %v before the first probe, want 0", got)
	}

	c.store(true, "status 200")
	if got := scrapeValue(t, c, "rmq_gate_last_probe_timestamp_seconds"); got != 1_700_000_000.5 {
		t.Errorf("rmq_gate_last_probe_timestamp_seconds = %v, want 1700000000.5", got)
	}
	if got := scrapeValue(t, c, "rmq_gate_failure_threshold"); got != 4 {
		t.Errorf("rmq_gate_failure_threshold = %v, want 4", got)
	}
}

// scrape registers c on a pedantic registry, which also checks that Describe
// and Collect agree, and gathers it once.
func scrape(t *testing.T, c prometheus.Collector, name string) (found bool, value float64, count uint64) {
	t.Helper()

	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(c)
	families, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		metric := family.GetMetric()[0]
		switch {
		case metric.GetHistogram() != nil:
			h := metric.GetHistogram()
			return true, h.GetSampleSum(), h.GetSampleCount()
		case metric.GetCounter() != nil:
			return true, metric.GetCounter().GetValue(), 0
		default:
			return true, metric.GetGauge().GetValue(), 0
		}
	}
	return false, 0, 0
}

func scrapeValue(t *testing.T, c prometheus.Collector, name string) float64 {
	t.Helper()

	found, value, _ := scrape(t, c, name)
	if !found {
		t.Fatalf("%s is not exported", name)
	}
	return value
}

func scrapeHistogram(t *testing.T, c prometheus.Collector, name string) (count uint64, sum float64) {
	t.Helper()

	found, sum, count := scrape(t, c, name)
	if !found {
		t.Fatalf("%s is not exported", name)
	}
	return count, sum
}
