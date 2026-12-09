package server

import (
	"errors"
	"io"
	"log/slog"
	"net"
	"net/netip"
	"testing"
	"time"

	"cluster-readiness-gate/internal/config"
	"cluster-readiness-gate/internal/logtest"
)

func TestConnectionLimits(t *testing.T) {
	a := netip.MustParseAddr("192.0.2.1")
	b := netip.MustParseAddr("192.0.2.2")
	c := netip.MustParseAddr("192.0.2.3")
	l := newGuardedListener(nil, 3, 2, true, nil, newServerMetrics())

	for i := range 2 {
		if full := l.acquire(a); full != "" {
			t.Fatalf("connection %d from a refused by the %s limit, want it accepted", i, full)
		}
	}
	if full := l.acquire(a); full != limitPerAddress {
		t.Fatalf("third connection from a: limit = %q, want %q", full, limitPerAddress)
	}
	if full := l.acquire(b); full != "" {
		t.Fatalf("first connection from b refused by the %s limit, want it accepted", full)
	}
	if full := l.acquire(c); full != limitTotal {
		t.Fatalf("connection over the total: limit = %q, want %q", full, limitTotal)
	}

	l.release(a)
	if full := l.acquire(c); full != "" {
		t.Fatalf("connection after a release refused by the %s limit, want it accepted", full)
	}

	for _, addr := range []netip.Addr{a, b, c} {
		l.release(addr)
	}
	if l.total != 0 || len(l.perAddr) != 0 {
		t.Errorf("after releasing everything: total = %d, per address = %v, want both empty", l.total, l.perAddr)
	}
}

func TestClosingAConnectionReleasesItsSlotOnce(t *testing.T) {
	releases := 0
	client, server := net.Pipe()
	defer client.Close()
	conn := &mutedConn{Conn: server, release: func() { releases++ }}

	_ = conn.Close()
	_ = conn.Close()
	if releases != 1 {
		t.Errorf("slot released %d times after two Close calls, want 1", releases)
	}
}

// TestConnectionsOverTheLimitAreRefused holds idle connections open on a real
// listener. Every test connection comes from 127.0.0.1, so the per-address cap
// is the one that trips.
func TestConnectionsOverTheLimitAreRefused(t *testing.T) {
	logs := logtest.New()
	srv := New(&config.Config{Path: "/ready-to-serve"}, &stubGate{ready: true}, logs.Logger())
	srv.maxConnsPerAddr = 2
	addr := startServer(t, srv)

	for range srv.maxConnsPerAddr {
		held := dial(t, addr)
		// A read that times out proves the server is holding the connection.
		_ = held.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		if _, err := held.Read(make([]byte, 1)); !isTimeout(err) {
			t.Fatalf("connection within the limit: read error = %v, want it held open", err)
		}
	}

	over := dial(t, addr)
	// Well inside readHeaderTimeout, so only the limit can have closed it.
	_ = over.SetReadDeadline(time.Now().Add(readHeaderTimeout / 2))
	if n, err := over.Read(make([]byte, 1)); n != 0 || isTimeout(err) {
		t.Fatalf("connection over the limit: read = %d bytes, %v; want it closed at once", n, err)
	}

	logtest.WaitFor(t, time.Second, "the refused connection to be logged", func() bool {
		return len(logs.At(slog.LevelWarn)) == 1
	})
	warning := logs.At(slog.LevelWarn)[0]
	if warning.Message != "refused connection" {
		t.Errorf("WARN message = %q, want the refused connection", warning.Message)
	}
	if got := logtest.AttrValue(warning, "limit").String(); got != limitPerAddress {
		t.Errorf("limit = %q, want %q", got, limitPerAddress)
	}
}

func dial(t *testing.T, addr string) net.Conn {
	t.Helper()

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout() && !errors.Is(err, io.EOF)
}
