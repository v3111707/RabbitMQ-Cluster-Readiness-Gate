package checker

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"cluster-readiness-gate/internal/config"
	"cluster-readiness-gate/internal/logtest"
)

func testConfig(url string) *config.Config {
	return &config.Config{
		CheckURL:         url,
		CheckInterval:    10 * time.Millisecond,
		CheckTimeout:     200 * time.Millisecond,
		StaleAfter:       time.Minute,
		FailureThreshold: 1,
	}
}

func TestFailureThreshold(t *testing.T) {
	logs := logtest.New()
	cfg := testConfig("http://localhost:15672/api")
	cfg.FailureThreshold = 3
	c := New(cfg, logs.Logger())
	c.store(true, "status 200")

	for failed := 1; failed < 3; failed++ {
		c.store(false, "unexpected status 503 Service Unavailable")
		if !isReady(c) {
			t.Fatalf("Ready() = false after %d failed probe(s), want true below the threshold of 3", failed)
		}
	}
	warnings := logs.At(slog.LevelWarn)
	if len(warnings) != 2 {
		t.Fatalf("WARN records = %v, want one per tolerated failure", logs.Messages(slog.LevelWarn))
	}
	if got := logtest.AttrValue(warnings[1], "failures").Any(); got != int64(2) {
		t.Errorf("second tolerated failure: failures = %v, want 2", got)
	}

	c.store(false, "unexpected status 503 Service Unavailable")
	if isReady(c) {
		t.Fatal("Ready() = true after 3 failed probes, want false at the threshold")
	}

	// There is no threshold on the way back.
	c.store(true, "status 200")
	if !isReady(c) {
		t.Fatal("Ready() = false after a successful probe, want true at once")
	}
}

func TestSuccessResetsTheFailureCount(t *testing.T) {
	logs := logtest.New()
	cfg := testConfig("http://localhost:15672/api")
	cfg.FailureThreshold = 3
	c := New(cfg, logs.Logger())
	c.store(true, "status 200")

	c.store(false, "request failed")
	c.store(false, "request failed")
	c.store(true, "status 200")
	if got := logs.Messages(slog.LevelInfo); !slices.Contains(got, "probe succeeded again") {
		t.Errorf("INFO records = %v, want the tolerated failures to be closed off", got)
	}

	c.store(false, "request failed")
	c.store(false, "request failed")
	if !isReady(c) {
		t.Fatal("Ready() = false after 2 failures following a success, want the count restarted")
	}
	c.store(false, "request failed")
	if isReady(c) {
		t.Fatal("Ready() = true after 3 failures in a row, want false")
	}
}

func TestFailureThresholdOnlyHoldsAReadyGate(t *testing.T) {
	cfg := testConfig("http://localhost:15672/api")
	cfg.FailureThreshold = 3
	c := New(cfg, discardLogger())

	// At start-up there is no ready state to hold on to.
	c.store(false, "request failed")
	if isReady(c) {
		t.Fatal("Ready() = true after a failed first probe, want false at once")
	}
}

// TestFailureThresholdDoesNotHoldAStaleGate: a stale gate already answers 503,
// so tolerating the failure would only refresh the timestamp and turn the
// answer back to 200 without a single successful probe.
func TestFailureThresholdDoesNotHoldAStaleGate(t *testing.T) {
	logs := logtest.New()
	cfg := testConfig("http://localhost:15672/api")
	cfg.FailureThreshold = 3
	cfg.StaleAfter = 5 * time.Second

	now := time.Now()
	c := New(cfg, logs.Logger())
	c.now = func() time.Time { return now }
	c.store(true, "status 200")
	c.store(false, "request failed")
	if got := scrapeValue(t, c, "rmq_gate_tolerated_failures_total"); got != 1 {
		t.Fatalf("rmq_gate_tolerated_failures_total = %v, want 1 while the result is fresh", got)
	}

	now = now.Add(5*time.Second + time.Millisecond)
	c.store(false, "request failed")
	if ready, reason := c.Ready(); ready || reason != ReasonNotReady {
		t.Fatalf("Ready() = %v, %q after a failed probe on a stale gate, want false, %q", ready, reason, ReasonNotReady)
	}
	if got := scrapeValue(t, c, "rmq_gate_tolerated_failures_total"); got != 1 {
		t.Errorf("rmq_gate_tolerated_failures_total = %v, want the failure on a stale gate left out", got)
	}

	// The gate went not ready, so no tolerated failures are left to close off.
	c.store(true, "status 200")
	if got := logs.Messages(slog.LevelInfo); slices.Contains(got, "probe succeeded again") {
		t.Errorf("INFO records = %v, want no tolerated failures carried past the stale episode", got)
	}
}

func TestProbe(t *testing.T) {
	tests := []struct {
		name      string
		handler   http.HandlerFunc
		wantReady bool
	}{
		{"200 is ready", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}, true},
		{"503 is not ready", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}, false},
		{"500 is not ready", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}, false},
		{"204 is not ready", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}, false},
		{"redirect is not ready, even to a 200", func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/elsewhere" {
				w.WriteHeader(http.StatusOK)
				return
			}
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		}, false},
		{"timeout is not ready", func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(400 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			upstream := httptest.NewServer(tt.handler)
			defer upstream.Close()

			c := New(testConfig(upstream.URL), discardLogger())
			ready, reason := probeOnce(c)
			if ready != tt.wantReady {
				t.Fatalf("probe() = %v (%s), want %v", ready, reason, tt.wantReady)
			}
			if reason == "" {
				t.Error("probe() returned an empty reason")
			}
		})
	}
}

func TestProbeConnectionRefused(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := upstream.URL
	upstream.Close()

	c := New(testConfig(url), discardLogger())
	if ready, reason := probeOnce(c); ready {
		t.Fatalf("probe() = true (%s), want false for a refused connection", reason)
	}
}

func TestReadyBeforeFirstProbe(t *testing.T) {
	c := New(testConfig("http://localhost:15672/api"), discardLogger())
	if isReady(c) {
		t.Fatal("Ready() = true before the first probe, want false")
	}
}

func TestReadyGoesStale(t *testing.T) {
	cfg := testConfig("http://localhost:15672/api")
	cfg.StaleAfter = 5 * time.Second

	now := time.Now()
	c := New(cfg, discardLogger())
	c.now = func() time.Time { return now }
	c.store(true, "status 200")

	if !isReady(c) {
		t.Fatal("Ready() = false right after a successful probe, want true")
	}

	now = now.Add(5 * time.Second)
	if !isReady(c) {
		t.Error("Ready() = false exactly at the staleness window, want true")
	}

	now = now.Add(time.Millisecond)
	if isReady(c) {
		t.Error("Ready() = true past the staleness window, want false")
	}
}

func TestRunTracksUpstreamState(t *testing.T) {
	var ready atomicBool
	ready.set(true)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if ready.get() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer upstream.Close()

	logs := logtest.New()
	c := New(testConfig(upstream.URL), logs.Logger())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()

	logtest.WaitFor(t, 2*time.Second, "gate to become ready", func() bool { return isReady(c) })

	ready.set(false)
	logtest.WaitFor(t, 2*time.Second, "gate to become not ready", func() bool { return !isReady(c) })

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run() did not return after the context was cancelled")
	}

	transitions := logs.Messages(slog.LevelInfo)
	if len(transitions) != 2 {
		t.Fatalf("logged %d transitions at INFO (%v), want 2", len(transitions), transitions)
	}
}

func TestStoreLogsOnlyTransitions(t *testing.T) {
	logs := logtest.New()
	c := New(testConfig("http://localhost:15672/api"), logs.Logger())

	c.store(false, "request failed")
	c.store(false, "request failed")
	c.store(true, "status 200")

	if got := len(logs.Messages(slog.LevelInfo)); got != 2 {
		t.Errorf("INFO records = %d, want 2 (unknown->not ready, not ready->ready)", got)
	}
	// Repeated identical results stay silent here; every probe is traced by
	// probe() at DEBUG instead.
	if got := logs.Messages(slog.LevelDebug); len(got) != 0 {
		t.Errorf("DEBUG records = %v, want none from store", got)
	}
}

func TestProbeIsTracedAtDebug(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	logs := logtest.New()
	c := New(testConfig(upstream.URL), logs.Logger())
	c.probe(context.Background())

	got := logs.Messages(slog.LevelDebug)
	want := []string{"probe started", "probe finished"}
	if !slices.Equal(got, want) {
		t.Fatalf("DEBUG records = %v, want %v", got, want)
	}

	finished := logs.At(slog.LevelDebug)[1]
	if ready := logtest.AttrValue(finished, "ready"); ready.Any() != true {
		t.Errorf("probe finished: ready = %v, want true", ready)
	}
	for _, key := range []string{"reason", "duration", "check_url"} {
		if logtest.AttrValue(finished, key).Equal(slog.Value{}) {
			t.Errorf("probe finished: attribute %q is missing", key)
		}
	}
}

func TestReadyExplainsRefusals(t *testing.T) {
	t.Run("no result yet", func(t *testing.T) {
		logs := logtest.New()
		c := New(testConfig("http://localhost:15672/api"), logs.Logger())

		if isReady(c) {
			t.Fatal("Ready() = true before the first probe, want false")
		}
		if got := logs.Messages(slog.LevelDebug); len(got) != 1 || !strings.Contains(got[0], "no probe has completed") {
			t.Errorf("DEBUG records = %v, want one explaining the missing result", got)
		}
		if got := logs.Messages(slog.LevelWarn); len(got) != 0 {
			t.Errorf("WARN records = %v, want none: start-up is not a fault", got)
		}
	})

	t.Run("stale result", func(t *testing.T) {
		cfg := testConfig("http://localhost:15672/api")
		cfg.StaleAfter = time.Second

		now := time.Now()
		logs := logtest.New()
		c := New(cfg, logs.Logger())
		c.now = func() time.Time { return now }
		c.store(true, "status 200")

		if !isReady(c) {
			t.Fatal("Ready() = false for a fresh result, want true")
		}
		if got := logs.Messages(slog.LevelWarn); len(got) != 0 {
			t.Errorf("WARN records = %v, want none while the gate answers ready", got)
		}

		now = now.Add(2 * time.Second)
		if isReady(c) {
			t.Fatal("Ready() = true for a stale result, want false")
		}

		records := logs.At(slog.LevelWarn)
		if len(records) != 1 || !strings.Contains(records[0].Message, "stale") {
			t.Fatalf("WARN records = %v, want one explaining staleness", logs.Messages(slog.LevelWarn))
		}
		if age := logtest.AttrValue(records[0], "age").String(); age != "2s" {
			t.Errorf("age = %q, want \"2s\": durations are logged the way operators read them", age)
		}
		if retained := logtest.AttrValue(records[0], "retained_result"); retained.Any() != true {
			t.Errorf("retained_result = %v, want true: the suppressed value is worth seeing", retained)
		}
	})
}

// TestStaleEpisodeIsAnnouncedOnce covers the flood a caller presenting the
// PowerDNS User-Agent could otherwise cause: every request against a stale
// result used to add a WARN line.
func TestStaleEpisodeIsAnnouncedOnce(t *testing.T) {
	cfg := testConfig("http://localhost:15672/api")
	cfg.StaleAfter = time.Second

	now := time.Now()
	logs := logtest.New()
	c := New(cfg, logs.Logger())
	c.now = func() time.Time { return now }
	c.store(true, "status 200")

	now = now.Add(2 * time.Second)
	for range 100 {
		if isReady(c) {
			t.Fatal("Ready() = true for a stale result, want false")
		}
	}
	if got := len(logs.Messages(slog.LevelWarn)); got != 1 {
		t.Fatalf("100 stale requests produced %d WARN records, want exactly one", got)
	}
	if got := len(logs.Messages(slog.LevelDebug)); got != 99 {
		t.Errorf("DEBUG records = %d, want 99: the rest of the episode is traced at DEBUG", got)
	}

	// A completed probe ends the episode; repeating the same value is silent in
	// store, so the INFO line comes from Ready.
	c.store(true, "status 200")
	if !isReady(c) {
		t.Fatal("Ready() = false for a fresh result, want true")
	}
	if got := logs.Messages(slog.LevelInfo); !slices.Contains(got, "retained result is fresh again") {
		t.Errorf("INFO records = %v, want the end of the stale episode", got)
	}

	// The next episode is announced again.
	now = now.Add(2 * time.Second)
	isReady(c)
	if got := logs.Messages(slog.LevelWarn); len(got) != 2 {
		t.Errorf("WARN records = %v, want a second one for the second episode", got)
	}
}

// isReady reports the answer of Ready without its reason.
func isReady(c *Checker) bool {
	ready, _ := c.Ready()
	return ready
}

// probeOnce runs a single probe and returns its verdict.
func probeOnce(c *Checker) (ready bool, reason string) {
	r := c.probe(context.Background())
	return r.ready, r.reason
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

type atomicBool struct {
	mu sync.RWMutex
	v  bool
}

func (a *atomicBool) set(v bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.v = v
}

func (a *atomicBool) get() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.v
}

func TestProbeIgnoresResponseBody(t *testing.T) {
	tests := []struct {
		name string
		body []byte
	}{
		{"body contradicts the status code", []byte(`{"status":"failed","reason":"alarms in effect"}`)},
		{"body is larger than the drain limit", make([]byte, 4*maxDrainedBody)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(tt.body)
			}))
			defer upstream.Close()

			c := New(testConfig(upstream.URL), discardLogger())
			if ready, reason := probeOnce(c); !ready {
				t.Fatalf("probe() = false (%s), want true: only the status code decides readiness", reason)
			}
		})
	}
}

func TestProbeRejectsUnusableURL(t *testing.T) {
	c := New(testConfig("http://localhost:15672/api\n"), discardLogger())

	ready, reason := probeOnce(c)
	if ready {
		t.Fatal("probe() = true for a URL that cannot be turned into a request, want false")
	}
	if !strings.Contains(reason, "request build failed") {
		t.Errorf("reason = %q, want it to mention that the request could not be built", reason)
	}
}

func TestProbeReusesConnection(t *testing.T) {
	var mu sync.Mutex
	connections := map[string]struct{}{}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		connections[r.RemoteAddr] = struct{}{}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"status":"ok"}`)
	}))
	defer upstream.Close()

	c := New(testConfig(upstream.URL), discardLogger())
	for i := range 3 {
		if ready, reason := probeOnce(c); !ready {
			t.Fatalf("probe %d = false (%s), want true", i, reason)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(connections) != 1 {
		t.Errorf("upstream saw %d connections for 3 probes, want 1: the body must be drained and closed", len(connections))
	}
}

func TestFirstProbeRunsImmediately(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	cfg := testConfig(upstream.URL)
	cfg.CheckInterval = time.Hour

	c := New(cfg, discardLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)

	// With an hour-long interval this can only pass if the loop probes before
	// its first wait.
	logtest.WaitFor(t, 2*time.Second, "the first probe to land", func() bool { return isReady(c) })
}

func TestProbesNeverOverlap(t *testing.T) {
	var inFlight concurrencyTracker

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		inFlight.enter()
		defer inFlight.leave()
		time.Sleep(30 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	cfg := testConfig(upstream.URL)
	cfg.CheckInterval = 5 * time.Millisecond // far shorter than the handler takes
	cfg.CheckTimeout = 2 * time.Second

	c := New(cfg, discardLogger())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()

	logtest.WaitFor(t, 2*time.Second, "a few probes to complete", func() bool { return inFlight.total() >= 3 })
	cancel()
	<-done

	if got := inFlight.max(); got != 1 {
		t.Errorf("peak concurrent probes = %d, want 1: probes must not overlap", got)
	}
}

func TestRunWaitsBetweenProbes(t *testing.T) {
	var probes logtest.Counter

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		probes.Inc()
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	cfg := testConfig(upstream.URL)
	cfg.CheckInterval = 100 * time.Millisecond

	c := New(cfg, discardLogger())
	ctx, cancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer cancel()
	c.Run(ctx)

	// Roughly four probes are expected; the bounds only have to catch a loop
	// that never repeats or one that spins without waiting.
	if got := probes.Value(); got < 2 || got > 8 {
		t.Errorf("%d probes in 350ms at a 100ms interval, want between 2 and 8", got)
	}
}

func TestRunStopsWhileProbeIsInFlight(t *testing.T) {
	var once sync.Once
	started := make(chan struct{})
	release := make(chan struct{})

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		once.Do(func() { close(started) })
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer upstream.Close()

	cfg := testConfig(upstream.URL)
	cfg.CheckTimeout = 5 * time.Second

	logs := logtest.New()
	c := New(cfg, logs.Logger())

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()

	<-started
	cancel()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run() did not return while a probe was in flight")
	}
	close(release)

	if isReady(c) {
		t.Error("Ready() = true after shutdown, want false")
	}
	if got := logs.Messages(slog.LevelInfo); len(got) != 0 {
		t.Errorf("logged %v for a probe cut short by shutdown, want no transition", got)
	}
}

func TestReadyIsSafeForConcurrentUse(t *testing.T) {
	c := New(testConfig("http://localhost:15672/api"), discardLogger())

	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 8 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					isReady(c)
				}
			}
		}()
	}

	for i := range 200 {
		c.store(i%2 == 0, "test")
	}
	close(stop)
	readers.Wait()
}

// concurrencyTracker records how many upstream requests were in flight at the
// same time.
type concurrencyTracker struct {
	mu      sync.Mutex
	current int
	peak    int
	started int
}

func (t *concurrencyTracker) enter() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.current++
	t.started++
	if t.current > t.peak {
		t.peak = t.current
	}
}

func (t *concurrencyTracker) leave() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.current--
}

func (t *concurrencyTracker) max() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.peak
}

func (t *concurrencyTracker) total() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.started
}

// TestProbeReusesConnectionUpToTheDrainLimit covers the largest body probe
// still reads in full. Draining to completion is what lets net/http hand the
// connection back to the pool, so this is the boundary where reuse stops being
// guaranteed by contract rather than by the transport's own best effort.
func TestProbeReusesConnectionUpToTheDrainLimit(t *testing.T) {
	var mu sync.Mutex
	connections := map[string]struct{}{}

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		connections[r.RemoteAddr] = struct{}{}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(make([]byte, maxDrainedBody))
	}))
	defer upstream.Close()

	c := New(testConfig(upstream.URL), discardLogger())
	for i := range 3 {
		if ready, reason := probeOnce(c); !ready {
			t.Fatalf("probe %d = false (%s), want true", i, reason)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(connections) != 1 {
		t.Errorf("upstream saw %d connections for 3 probes, want 1: a body up to the drain limit is read in full", len(connections))
	}
}
