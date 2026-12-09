// Package logtest provides the slog handler and polling helpers shared by the
// sidecar's test packages.
package logtest

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// Capturing is a slog.Handler that records every record it admits, so tests can
// assert on levels, messages and attributes.
type Capturing struct {
	mu      sync.Mutex
	records []slog.Record
}

// New returns a handler that admits every level, DEBUG included.
func New() *Capturing {
	return &Capturing{}
}

// Logger returns a logger writing into h.
func (h *Capturing) Logger() *slog.Logger { return slog.New(h) }

func (h *Capturing) Enabled(context.Context, slog.Level) bool { return true }

func (h *Capturing) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r)
	return nil
}

func (h *Capturing) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *Capturing) WithGroup(string) slog.Handler { return h }

// At returns the records logged at exactly level.
func (h *Capturing) At(level slog.Level) []slog.Record {
	h.mu.Lock()
	defer h.mu.Unlock()

	var matching []slog.Record
	for _, r := range h.records {
		if r.Level == level {
			matching = append(matching, r)
		}
	}
	return matching
}

// Messages returns the messages logged at exactly level.
func (h *Capturing) Messages(level slog.Level) []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	var messages []string
	for _, r := range h.records {
		if r.Level == level {
			messages = append(messages, strings.TrimSpace(r.Message))
		}
	}
	return messages
}

// AttrValue returns the value of key in r, or the zero Value when it is absent.
func AttrValue(r slog.Record, key string) slog.Value {
	var found slog.Value
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			found = a.Value
			return false
		}
		return true
	})
	return found
}

// WaitFor polls condition until it holds, failing the test after timeout.
func WaitFor(t *testing.T, timeout time.Duration, what string, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// Counter is a concurrency-safe tally of events observed by a test stub.
type Counter struct {
	mu sync.Mutex
	n  int
}

// Inc records one event.
func (c *Counter) Inc() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
}

// Value returns the number of events recorded so far.
func (c *Counter) Value() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}
