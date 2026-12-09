# RabbitMQ Cluster Readiness Gate

## Overview

This Go sidecar provides PowerDNS with an HTTP endpoint for checking whether a RabbitMQ node is ready to serve clients. Some load balancers keep their listening port open even when the RabbitMQ node behind them is unavailable, so checking the port alone cannot confirm that the node is ready. The gate polls the node independently and answers from its last completed check, returning HTTP `503` when the result is missing or too old to use.

*Written by an LLM from [spec.md](spec.md) and reviewed by a human.*

## Features

- **Independent polling.** Readiness requests reuse one result. A slow probe delays the next probe, so requests to RabbitMQ never overlap.
- **Configurable failure tolerance.** A ready node can stay ready through a short run of failed probes. One successful probe restores readiness immediately.
- **Caller filtering.** The readiness listener checks the PowerDNS user agent and an optional shared token. It closes rejected connections without sending an HTTP response.
- **Probe and request diagnostics.** A separate Prometheus listener exposes probe outcomes, result age via a timestamp, and the reasons that callers received `503` or were rejected.

## Integrations

- **RabbitMQ Management HTTP API**: read — one node's client readiness via `GET /api/health/checks/ready-to-serve-clients` by default.
- **PowerDNS**: serve — cached node readiness to incoming HTTP checks.
- **Prometheus**: expose — gate, Go runtime, and process metrics for scraping.

## How It Works

1. On startup the gate validates its environment, binds both HTTP ports, and starts the first probe immediately. Until a probe completes, an accepted readiness request gets `503`.
2. The poller sends a GET to the configured URL. Only HTTP `200` succeeds. Redirects are left unfollowed, other status codes and request errors count as failures, and the response body does not determine readiness.
3. Each completed probe updates an in-memory timestamp and failure count. Success resets the count and marks the node ready. A failure leaves a **fresh, ready** node ready only while the count is below the configured threshold. Even a tolerated failure refreshes the timestamp. A failure after the result has gone stale takes effect immediately.
4. On each accepted request, the gate checks the age of the result. It returns `200` only if the stored state is ready and the age is within the staleness window. The poller waits the configured interval **after each probe finishes**, then repeats regardless of the previous outcome. Restarting clears the state.

## Requirements

- To build from source, Go 1.26.0 or later and access to the modules in [go.mod](go.mod).
- To report a ready node, a reachable RabbitMQ Management HTTP endpoint that returns `200` when that node can accept clients.
- For the local example, Docker with Compose and `curl`. The gate needs two available TCP ports (defaults `9090` and `9091`). The Compose service also uses loopback ports `15672` and `5672`.

## Installation

Build the binary from the repository root.

```sh
go build -o bin/cluster-readiness-gate ./cmd/cluster-readiness-gate
```

## Quick Start

Start the local broker, then run the gate in the foreground on the host. The [Compose file](docker-compose.yml) starts RabbitMQ with its Management API published on loopback. The gate's defaults point to that endpoint.

```sh
docker compose up -d rabbitmq
./bin/cluster-readiness-gate
```

In another terminal, issue a GET with the required user agent and display the HTTP status.

```sh
curl -sS -o /dev/null -w '%{http_code}\n' -A PowerDNS http://127.0.0.1:9090/ready-to-serve
curl -fsS http://127.0.0.1:9091/metrics | grep '^rmq_gate_ready '
```

While RabbitMQ starts, the gate can return `503` and the gauge can read `0`. After the first successful probe, expect `200` and `rmq_gate_ready 1`. Stop the foreground gate with Ctrl-C. To stop the example broker, run `docker compose stop rabbitmq`.

## Usage

Set environment variables before launching the binary. This example tolerates two consecutive failures while the gate is ready and fresh. A third failure changes the answer to `503`.

```sh
RMQ_GATE_FAILURE_THRESHOLD=3 ./bin/cluster-readiness-gate
```

If the gate has a token configured, supply the matching value in the caller's `Auth` header. This example reads the token from the caller's shell.

```sh
curl -sS -o /dev/null -w '%{http_code}\n' -A PowerDNS \
  -H "Auth: ${RMQ_GATE_AUTH_TOKEN}" http://127.0.0.1:9090/ready-to-serve
```

## Configuration

The gate reads these environment variables once at startup. It has no application CLI flags.

| Name | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `RMQ_GATE_PORT` | Integer | No | `9090` | Readiness listen port, 1–65535. |
| `RMQ_GATE_METRICS_PORT` | Integer | No | `9091` | Metrics listen port, 1–65535. Must differ from the readiness port. |
| `RMQ_GATE_CHECK_URL` | URL | No | `http://localhost:15672/api/health/checks/ready-to-serve-clients` | Absolute HTTP or HTTPS probe URL with a host. The effective URL is logged at startup. |
| `RMQ_GATE_PATH` | String | No | `/ready-to-serve` | Exact readiness request path. Must start with `/`. |
| `RMQ_GATE_CHECK_INTERVAL` | Go duration | No | `2s` | Positive delay between probe completion and the next start. |
| `RMQ_GATE_CHECK_TIMEOUT` | Go duration | No | `3s` | Positive timeout for one probe. |
| `RMQ_GATE_STALE_AFTER` | Go duration | No | `10s` | Maximum age of the last completed probe. Must be positive. |
| `RMQ_GATE_FAILURE_THRESHOLD` | Integer | No | `1` | Consecutive failures that turn a fresh, ready gate to unavailable. Minimum 1. |
| `RMQ_GATE_LOG_LEVEL` | Enum | No | `info` | `debug`, `info`, `warn`, or `error`, case-insensitive. |
| `RMQ_GATE_AUTH_TOKEN` | String | No | Unset | Incoming readiness token. If set, it must contain at least 16 printable ASCII characters without spaces. An explicitly empty value is invalid. |

Allow more than `CHECK_INTERVAL + CHECK_TIMEOUT` for `STALE_AFTER` if a single slow probe should leave a fresh result available. The gate logs a startup warning when the window is equal to or shorter than that sum.

## API Reference

Both listeners serve HTTP on all interfaces.

| Default endpoint | Request | Result |
| --- | --- | --- |
| `:9090/ready-to-serve` | GET on the exact configured path. `User-Agent` must start with `powerdns` (case-insensitive). Include `Auth` when a token is configured. | Empty body with `200` for fresh and ready, or `503` for not ready, stale, or no completed probe. A rejected caller, method, or path gets a closed connection with no HTTP status. |
| `:9091/metrics` | GET on the fixed path `/metrics`. HEAD is also accepted. Scrapers need no readiness headers. | GET returns Prometheus metrics, including `rmq_gate_ready` evaluated at scrape time. Excess scrapes receive `503` when four are already in flight. |

Both listeners use 2-second read and write timeouts. Readiness allows one request per connection and up to 256 open connections (16 per source IP). Metrics allows 32 open connections (8 per source IP). Over-limit connections are closed on accept.

## Architecture

One process runs the [background poller](internal/checker) and [two HTTP listeners](internal/server). The poller owns the retained result. The readiness handler and metrics collector read that state independently, so serving either endpoint causes no upstream request. The [entry point](cmd/cluster-readiness-gate/main.go) coordinates startup and shutdown.

## Deployment

Run one gate alongside each RabbitMQ node PowerDNS should check. In a shared network namespace such as a Kubernetes pod, the default probe URL reaches the broker on loopback. For a broker elsewhere, set `RMQ_GATE_CHECK_URL` to the node's reachable readiness URL. Point PowerDNS at the gate's readiness port and Prometheus at its metrics port.

For release tags matching `vX.Y.Z` with numeric components, [GitLab CI](.gitlab-ci.yml) runs its checks and uses `ko` to build and push a Linux image for amd64 and arm64. The image reference is `${docker_repo}/rabbitmq-cluster-readiness-gate:X.Y.Z`, with the leading `v` removed.

On SIGTERM or SIGINT the gate cancels polling and gives in-flight HTTP requests up to five seconds to finish. A probe interrupted by shutdown is discarded. A clean signal shutdown exits with status `0`. Invalid configuration, a bind or serve failure on either listener, or a failed HTTP shutdown exits with status `1`.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Readiness returns `503` | Inspect `rmq_gate_responses_total{code="503"}` by `reason`: `no_result` means the first probe is pending, `stale` means the last completion is too old, and `not_ready` means the retained state is unavailable. Check `rmq_gate_last_probe_timestamp_seconds` and `rmq_gate_probes_total` by `result` (`ok`, `bad_status`, `timeout`, `error`). |
| curl reports an empty reply | Use a GET with `-A PowerDNS`, the configured path, and the matching `Auth` header if enabled. `curl -I` sends HEAD and is rejected. Inspect `rmq_gate_rejected_requests_total` by reason and `rmq_gate_refused_connections_total` for readiness connection limits. |
| The gate exits at startup | Check stderr for a JSON configuration error. Check stdout for a bind error and confirm that both configured ports are distinct and available. |
| The upstream status or timing is unclear | Run with `RMQ_GATE_LOG_LEVEL=debug` for per-probe results and durations on stdout. Query the configured check URL from the gate's network namespace to see the status RabbitMQ returns. |
