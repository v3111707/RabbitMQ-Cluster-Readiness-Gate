# RabbitMQ Cluster Readiness Gate

## Purpose

Build a Go HTTP sidecar that reports whether a RabbitMQ cluster is ready to
accept client traffic. The endpoint is intended exclusively for PowerDNS.

## RabbitMQ readiness source

The sidecar SHALL periodically query the following local RabbitMQ Management
API endpoint:

```
http://localhost:15672/api/health/checks/ready-to-serve-clients
```

The URL is configurable through an environment variable.

This endpoint does not require authentication.

RabbitMQ is ready only when the request returns HTTP `200`. A connection
failure, a timeout, or any other HTTP status means that RabbitMQ is not ready.

The response body SHALL be ignored; only the status code is evaluated.

HTTP redirects SHALL NOT be followed. A `3xx` response means not ready.

Each probe request SHALL use a timeout of `3s` by default, configurable through
an environment variable.

## Readiness checking

A dedicated, independent background goroutine SHALL query the RabbitMQ endpoint
every 2 seconds by default and retain the most recent readiness result. Its
execution SHALL be independent of HTTP request handling. The polling interval
is configurable through an environment variable.

The HTTP-serving goroutine SHALL use this retained result; it must not invoke
the RabbitMQ API for every incoming request.

Polling is sequential: the next probe starts only after the previous one has
finished, then waits for the interval. Probes therefore never overlap, even
when `CHECK_TIMEOUT` exceeds `CHECK_INTERVAL`.

### Initial state

The retained result SHALL be initialized to "not ready". The HTTP server starts
serving immediately and answers `503` until the first probe has completed
successfully. The first probe SHALL run immediately at start-up, without
waiting for the first interval to elapse.

### Staleness

The sidecar SHALL retain the timestamp of the last completed probe. If that
timestamp is older than `RMQ_GATE_STALE_AFTER` (default `10s`),
the retained result SHALL be treated as "not ready" regardless of its value.
This protects against a stalled or dead polling goroutine.

A probe tolerated by the failure threshold below is still a completed probe:
it refreshes the timestamp.

### Failure threshold

A ready gate SHALL turn "not ready" only after
`RMQ_GATE_FAILURE_THRESHOLD` (default `1`) probes in a row have failed. A
failed probe below the threshold leaves the retained result "ready" and is
logged at `WARN` with the count. A successful probe resets the count and makes
the gate ready immediately: there is no threshold in that direction. Before
the first result, and while the gate is already "not ready", a failed probe
takes effect immediately. A result that has already gone stale is not held
either: the gate is answering `503`, so the failed probe takes effect
immediately.

With threshold `N` the gate turns "not ready" at most
`N × (CHECK_INTERVAL + CHECK_TIMEOUT)` after RabbitMQ starts failing.

## HTTP interface

The sidecar exposes one readiness endpoint for PowerDNS.

| Setting | Default | Configurable through ENV |
| --- | --- | --- |
| Listen address | `0.0.0.0` | No |
| Listen port | `9090` | Yes |
| Readiness path | `/ready-to-serve` | Yes |

The start-up log reports the address actually bound rather than the configured
one. `0.0.0.0` is a wildcard, so on a dual-stack host the resulting socket is
reported as `[::]:9090` and accepts both IPv4 and IPv6.

For an allowed request, the endpoint returns an empty response body with:

| RabbitMQ state | HTTP status |
| --- | --- |
| Ready | `200` |
| Not ready | `503` |

Only the `GET` method on the configured readiness path is served. Any other
method, or any other path, SHALL be aborted exactly like a rejected caller (see
below) — no HTTP response data is written. This includes `OPTIONS *`, which the
Go HTTP server would otherwise answer by itself.

Request headers SHALL be capped at 8 KiB, well below the 1 MB default of the
Go HTTP server, so that a single hostile request cannot make the sidecar buffer
and log an arbitrarily large value.

Requests the Go HTTP server would answer by itself, before the handler runs —
a malformed request, headers over the cap, an unknown `Expect`, an unsupported
protocol version — SHALL get no HTTP response data either: every accepted
connection stays mute until the handler accepts a request on it. Keep-alive is
disabled, so each connection carries one request and is closed after the
response.

Connections are bounded in time and number. Reading the request headers,
reading the request and writing the response each time out after 2 seconds. At
most 256 connections are open at once, and at most 16 from one source address;
a connection over either cap is closed as soon as it is accepted, without
reading or writing anything, and logged at `WARN` with the same rate limit as a
rejected caller.

The readiness port exposes nothing else: no `/healthz`, and metrics are served
on a port of their own (see [Metrics](#metrics)). The sidecar container is
expected to run without Kubernetes liveness or readiness probes, because probe
traffic would be aborted by the caller filter.

## Caller filtering

The sidecar SHALL inspect the `User-Agent` request header.

- The header value is lower-cased and a request is allowed only when the result
  starts with `powerdns` (i.e. the match is case-insensitive).
- When `RMQ_GATE_AUTH_TOKEN` is set, a request SHALL also carry
  the header `Auth: <token>`. The presented and the configured token are
  compared as SHA-256 digests in constant time, and neither is ever logged.
- For an absent or non-matching `User-Agent`, or a missing or wrong token, the
  server SHALL abort the request connection without writing HTTP response
  data. The intended Go behaviour is equivalent to
  `panic(http.ErrAbortHandler)`.
- Rejected requests SHALL be logged at `WARN` level, including the failed check
  (`reason`: `user_agent` or `auth_token`), the received `User-Agent` value
  and the remote address. Because the port is
  unauthenticated and reachable by anything that can route to the pod, these
  lines are rate limited to at most one per second; the line that ends a
  silent window carries a `suppressed` count of the rejections it stands for.
  Caller-controlled values (`User-Agent`, path) SHALL be truncated before they
  reach the log.

The caller filter is applied to all requests, before path and method matching.

## Metrics

The sidecar SHALL serve Prometheus metrics on `GET /metrics` at
`0.0.0.0:RMQ_GATE_METRICS_PORT` (default `9091`), a listener separate from
the readiness endpoint. The metrics port has no caller filter and no muted
connections, so that Prometheus can scrape it; any other method answers `405`
and any other path `404`. It is bounded instead by 2 second read and write
timeouts, the 8 KiB header cap, at most 4 scrapes in flight (the excess gets
`503`), and at most 32 open connections, 8 from one source address; a
connection over either cap is closed as soon as it is accepted and logged like
one refused on the readiness port. The caps keep a flood on this port from
exhausting the process the readiness endpoint lives in.

Metrics are exported through `github.com/prometheus/client_golang` from a
registry of the sidecar's own, not the global default one:

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `rmq_gate_ready` | gauge | | `1` when the readiness endpoint would answer `200` at scrape time, `0` otherwise; a stale result counts as `0` |
| `rmq_gate_last_probe_timestamp_seconds` | gauge | | Unix time of the last completed probe, `0` before the first one |
| `rmq_gate_consecutive_failures` | gauge | | Failed probes in a row, whatever the gate state; reset only by a successful probe |
| `rmq_gate_failure_threshold` | gauge | | The configured `FAILURE_THRESHOLD` |
| `rmq_gate_transitions_total` | counter | `to` = `ready`, `not_ready` | Changes of the retained probe result, counted where the `readiness changed` line is logged |
| `rmq_gate_tolerated_failures_total` | counter | | Failed probes tolerated below the failure threshold |
| `rmq_gate_failure_streak_length` | histogram | | Length of a run of failed probes, observed when a successful probe ends it; buckets `1, 2, 3, 5, 10, 20, 50, 100` |
| `rmq_gate_probes_total` | counter | `result` = `ok`, `bad_status`, `timeout`, `error` | Completed probes by outcome; a probe cut short by shutdown is not counted |
| `rmq_gate_probe_duration_seconds` | histogram | | Duration of completed probes; buckets `0.005` to `10` seconds |
| `rmq_gate_responses_total` | counter | `code` = `200`, `503`; `reason` = `ready`, `not_ready`, `stale`, `no_result` | Readiness responses sent to allowed callers |
| `rmq_gate_rejected_requests_total` | counter | `reason` = `user_agent`, `auth_token`, `method_path` | Requests aborted without a response; every one is counted, unlike the rate-limited log |
| `rmq_gate_refused_connections_total` | counter | `limit` = `total`, `per_address` | Connections closed on accept by a connection cap |
| `rmq_gate_open_connections` | gauge | | Connections currently open on the readiness port |
| `rmq_gate_build_info` | gauge | `version`, `revision`, `goversion` | Always `1`; labels taken from the build information the Go toolchain embeds, `unknown` when absent |

The standard `go_*` and `process_*` collectors are registered as well.

A probe counts as `timeout` when its error is a deadline or a network timeout.
Every label value listed above is exported from the start with a zero value.

No label SHALL carry a caller-controlled value such as the remote address or
the `User-Agent`: the readiness port is reachable by anything that can route to
the pod, and such a label would let any caller grow the number of series.

Reading the gauges SHALL have no side effects: a scrape neither starts nor ends
a stale episode, and logs nothing.

## Configuration

All sidecar environment variables SHALL use the common prefix
`RMQ_GATE_`. The initial configuration surface is:

| Variable | Meaning | Default |
| --- | --- | --- |
| `RMQ_GATE_PORT` | HTTP listen port | `9090` |
| `RMQ_GATE_METRICS_PORT` | Metrics listen port | `9091` |
| `RMQ_GATE_CHECK_URL` | URL to check | `http://localhost:15672/api/health/checks/ready-to-serve-clients` |
| `RMQ_GATE_PATH` | Readiness endpoint path | `/ready-to-serve` |
| `RMQ_GATE_CHECK_INTERVAL` | RabbitMQ polling interval | `2s` |
| `RMQ_GATE_CHECK_TIMEOUT` | Timeout of a single probe request | `3s` |
| `RMQ_GATE_STALE_AFTER` | Age after which the retained result counts as not ready | `10s` |
| `RMQ_GATE_FAILURE_THRESHOLD` | Failed probes in a row before a ready gate turns not ready | `1` |
| `RMQ_GATE_LOG_LEVEL` | Log level (`debug`, `info`, `warn`, `error`) | `info` |
| `RMQ_GATE_AUTH_TOKEN` | Token every caller must present in the `Auth` header; unset disables the check | unset |

### Validation

Configuration is validated once at start-up. On any invalid value the process
SHALL log the error and exit with a non-zero status (fail fast); it SHALL NOT
silently fall back to a default. Validation rules:

- `PORT` is an integer in `1..65535`.
- `METRICS_PORT` is an integer in `1..65535`, different from `PORT`.
- `CHECK_URL` is a valid absolute `http`/`https` URL.
- `PATH` starts with `/`.
- `CHECK_INTERVAL`, `CHECK_TIMEOUT`, `STALE_AFTER` are positive Go durations.
- `FAILURE_THRESHOLD` is an integer, at least `1`.
- `LOG_LEVEL` is one of `debug`, `info`, `warn`, `error`.
- `AUTH_TOKEN`, when set, is at least 16 printable ASCII characters without
  spaces. Setting it to an empty value is an error, not a way to disable the
  check. Error messages never quote the token.

Relations between the durations are deliberately NOT enforced: any positive
combination is accepted. As the one safeguard, the sidecar logs a non-fatal
`WARN` at start-up when `STALE_AFTER` <= `CHECK_INTERVAL` + `CHECK_TIMEOUT`,
because such a combination can let a slow probe look stale and keep the gate
at `503`. Equality is included deliberately: the worst-case age of the retained
result is exactly `CHECK_INTERVAL` + `CHECK_TIMEOUT`, so a stale window of that
size leaves no room for timer jitter and can drop a healthy node out of DNS.
The default `STALE_AFTER` is twice that sum.

## Logging

Logging uses the standard library `log/slog` with the JSON handler, writing to
stdout. The level is set from `RMQ_GATE_LOG_LEVEL`.

| Event | Level |
| --- | --- |
| Effective configuration at start-up | `INFO` |
| Listener start, once per listener (readiness and metrics) | `INFO` |
| Readiness state transition (`ready` ↔ `not ready`), including the reason | `INFO` |
| Retained result fresh again after a stale episode | `INFO` |
| Successful probe after failures tolerated by the threshold (with their count) | `INFO` |
| Start and completion of graceful shutdown | `INFO` |
| Rejected caller (`User-Agent` or token filter) | `WARN` |
| Connection refused by a connection cap | `WARN` |
| Questionable configuration advisory at start-up | `WARN` |
| Retained result found stale, once per stale episode (with its age) | `WARN` |
| Failed probe tolerated below the failure threshold (with the count and reason) | `WARN` |
| Configuration or listener start-up failure | `ERROR` |
| Probe start, and probe outcome with its reason and latency | `DEBUG` |
| A request answered "not ready" because no probe has completed yet, or because the retained result is stale (with its age), apart from the first one of a stale episode | `DEBUG` |
| Served readiness response (status, caller `User-Agent`) | `DEBUG` |
| Request rejected by path or method | `DEBUG` |
| Poller start and stop, server close during shutdown | `DEBUG` |

At the default `info` level a healthy sidecar is silent after start-up until
the readiness state changes, so every line deserves attention. `debug` traces
each probe and each served request: roughly two lines per polling interval
plus one line per request. Repeated identical probe results never produce a
second `INFO` line.

## Lifecycle

Both listening sockets, readiness and metrics, SHALL be bound before the
sidecar logs that it is listening, so the start-up log never reports an address
it failed to acquire. Failing to bind either one is fatal: the sidecar releases
what it has bound, logs the error and exits non-zero. Either server failing
while running shuts the sidecar down with a non-zero status.

On `SIGTERM` or `SIGINT` the sidecar SHALL shut down gracefully: stop accepting
new connections on both listeners, let in-flight requests finish within a 5
second shutdown timeout, cancel the polling goroutine, and exit with status
`0`.

## Implementation

| Item | Decision |
| --- | --- |
| Go version | `1.26` |
| Module path | `cluster-readiness-gate` |
| Binary name | `cluster-readiness-gate` |
| Entry point | `cmd/cluster-readiness-gate/main.go` |
| Internal packages | `internal/config`, `internal/checker`, `internal/server`, `internal/logtest` (test helpers) |
| Dependencies | third-party libraries are allowed; environment parsing uses `github.com/caarlos0/env/v11`, metrics use `github.com/prometheus/client_golang`, everything else stays on the standard library |

The deliverable of the first version is Go source code and unit tests only. No
Dockerfile, Makefile, CI pipeline, Helm chart, or Kubernetes manifests are in
scope.

## Scope

Authentication is limited to the optional `Auth` token, and hysteresis to the
failure threshold. There is intentionally no authorization, network access
control, or retry policy beyond the periodic health check.
