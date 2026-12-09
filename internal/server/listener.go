package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"sync/atomic"
)

// errMuted is what net/http gets back when it writes to a connection the
// handler has not unmuted. Like an abort, it makes net/http drop the connection.
var errMuted = errors.New("connection is muted: no request on it was accepted")

// Names of the connection limits, as logged when one of them refuses a
// connection.
const (
	limitTotal      = "total"
	limitPerAddress = "per_address"
)

// guardedListener caps concurrent connections, in total and per source
// address. A muted listener hands out every connection it accepts muted; the
// metrics port, which answers any caller, uses an unmuted one for the caps
// alone.
type guardedListener struct {
	net.Listener
	maxTotal   int
	maxPerAddr int
	muted      bool
	refused    *rejectionLog
	// metrics is nil on the metrics port: the connection instruments describe
	// the readiness port only.
	metrics *serverMetrics

	mu      sync.Mutex
	total   int
	perAddr map[netip.Addr]int
}

func newGuardedListener(l net.Listener, maxTotal, maxPerAddr int, muted bool, refused *rejectionLog, m *serverMetrics) *guardedListener {
	return &guardedListener{
		Listener:   l,
		maxTotal:   maxTotal,
		maxPerAddr: maxPerAddr,
		muted:      muted,
		refused:    refused,
		metrics:    m,
		perAddr:    make(map[netip.Addr]int),
	}
}

// Accept returns the next connection within the limits. A connection over a
// limit is closed straight away, before anything is read from or written to
// it, and Accept moves on to the next one.
func (l *guardedListener) Accept() (net.Conn, error) {
	for {
		conn, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}

		addr := remoteAddr(conn)
		if limit := l.acquire(addr); limit != "" {
			if l.metrics != nil {
				l.metrics.refused.WithLabelValues(limit).Inc()
			}
			l.logRefused(conn, limit)
			_ = conn.Close()
			continue
		}
		c := &mutedConn{Conn: conn, release: func() { l.release(addr) }}
		c.unmuted.Store(!l.muted)
		return c, nil
	}
}

// acquire takes a connection slot for addr, or names the limit that is full.
func (l *guardedListener) acquire(addr netip.Addr) (full string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	switch {
	case l.total >= l.maxTotal:
		return limitTotal
	case l.perAddr[addr] >= l.maxPerAddr:
		return limitPerAddress
	}
	l.total++
	l.perAddr[addr]++
	if l.metrics != nil {
		l.metrics.open.Inc()
	}
	return ""
}

func (l *guardedListener) release(addr netip.Addr) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.total--
	if l.metrics != nil {
		l.metrics.open.Dec()
	}
	l.perAddr[addr]--
	if l.perAddr[addr] == 0 {
		delete(l.perAddr, addr)
	}
}

func (l *guardedListener) logRefused(conn net.Conn, limit string) {
	suppressed, ok := l.refused.take()
	if !ok {
		return
	}
	attrs := []slog.Attr{
		slog.String("limit", limit),
		slog.String("local_addr", conn.LocalAddr().String()),
		slog.String("remote_addr", conn.RemoteAddr().String()),
	}
	if suppressed > 0 {
		attrs = append(attrs, slog.Int("suppressed", suppressed))
	}
	l.refused.log.LogAttrs(context.Background(), slog.LevelWarn, "refused connection", attrs...)
}

// remoteAddr returns the source address of conn. An IPv4 client of the
// dual-stack socket is unmapped, so it shares a counter with its plain form.
func remoteAddr(conn net.Conn) netip.Addr {
	if tcp, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		return tcp.AddrPort().Addr().Unmap()
	}
	return netip.Addr{}
}

// mutedConn refuses every write until the handler unmutes it; one accepted by
// an unmuted listener starts out unmuted. net/http answers
// some requests by itself, before any handler runs: 400 for a malformed
// request, 431 for oversized headers, 417 for an unknown Expect, 505 for an
// unsupported protocol version. Muting by default treats those requests like a
// rejected caller: the connection closes without a single byte written.
//
// Closing the connection gives its slot back to the listener, exactly once.
type mutedConn struct {
	net.Conn
	unmuted atomic.Bool

	release   func()
	closeOnce sync.Once
}

func (c *mutedConn) Write(p []byte) (int, error) {
	if !c.unmuted.Load() {
		return 0, errMuted
	}
	return c.Conn.Write(p)
}

func (c *mutedConn) Close() error {
	err := c.Conn.Close()
	c.closeOnce.Do(c.release)
	return err
}

type connKey struct{}

// withConn is the http.Server ConnContext hook: it makes the accepted
// connection reachable from the handler, which unmutes it.
func withConn(ctx context.Context, conn net.Conn) context.Context {
	return context.WithValue(ctx, connKey{}, conn)
}

// unmute lets net/http write the response to r. A connection that did not come
// through guardedListener, such as one from httptest, has nothing to unmute.
func unmute(r *http.Request) {
	if conn, ok := r.Context().Value(connKey{}).(*mutedConn); ok {
		conn.unmuted.Store(true)
	}
}
