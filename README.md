# job-runner

A Go service for durable, observable background jobs and recurring schedules on PostgreSQL.

## Motivation

Cron runs on one box. A crash can lose a job, and a log line may be the only record of whether it ran.

## Features

Run `make smoke` for a disposable instance, readiness check, metrics scrape and shutdown. From the [clean-clone smoke transcript](docs/evidence/smoke.log)

```text
jobrunner_jobs{status="dead"} 0
jobrunner_jobs{status="failed"} 0
jobrunner_jobs{status="queued"} 0
jobrunner_jobs{status="running"} 0
jobrunner_jobs{status="succeeded"} 0
```

Delivery is **at least once**. PostgreSQL grants one live lease per job, so valid owners never execute concurrently. Enqueue is deduplicated when a key is supplied. A process paused beyond expiry can resume after a replacement starts. The old generation cannot mutate job state, but handler code and external effects can overlap. Make every handler idempotent and honor cancellation.

## Quick start

Use Linux with Go 1.25.5 or newer, Docker Engine, Make, Bash, OpenSSL and curl. From a fresh checkout run

```sh
docker pull postgres:16
make run
```

In a second terminal submit a deliberately failing callback on an isolated development machine.

```sh
curl -sS -H 'Idempotency-Key: demo' -d '{"kind":"http_callback","payload":{"url":"http://127.0.0.1:8080/healthz"},"max_attempts":2}' http://127.0.0.1:8080/jobs
curl -sS http://127.0.0.1:8080/jobs/1
curl -sS http://127.0.0.1:8080/dead
curl -sS -X POST http://127.0.0.1:8080/jobs/1/retry
```

The callback POST receives 405 from the GET-only health endpoint. Wait for two attempts before inspecting the dead list. Ctrl-C stops the demo and removes its database. Each Make target creates its own fresh container from the cached image.

## Configuration and usage

Build with `make build`. Set `DATABASE_URL` to a dedicated empty PostgreSQL database and run `./job-runner serve`. Startup applies [001_init.sql](migrations/001_init.sql) under a transaction advisory lock. Configure trusted network access before exposing the listener. The API has no authentication, returns payloads and lets callers specify outbound callback URLs. Restrict egress and allow only trusted submitters. Keep secrets out of payloads and keys.

Register handlers in main before starting goroutines using `kinds.Register(kind, func(ctx context.Context, job Job) error { ... })` on every replica. The sample sends an empty POST to payload.url with the decimal job ID as Idempotency-Key. Only 2xx succeeds. Redirects fail.

| Method and path | Contract |
|---|---|
| POST /jobs | JSON kind, payload, optional integer priority (higher first), run_at (RFC3339, defaults to now), max_attempts (default 5) |
| GET /jobs/{id} | Current status, failed attempt count, timestamps and generation |
| GET /dead | Exhausted jobs |
| POST /jobs/{id}/retry | Requeue dead job immediately with attempts reset and generation preserved |
| POST /schedules | JSON kind, payload, cron_expr such as `*/5 * * * *` in UTC |
| GET /schedules | Stored schedules and next tick |
| GET /healthz, /readyz, /metrics | Process, database connectivity, Prometheus |

Both creation endpoints accept an optional Idempotency-Key. First write wins per table. Success returns 200, invalid requests 400, missing matches 404 and storage failures 503. JSON requests are limited to 1 MiB.

Serve flags override uppercase environment variables with dashes converted to underscores. Defaults are `-addr=:8080 -api=true -worker=true -scheduler=true -concurrency=2 -lease=30s -timeout=1m -drain=10s -retry-base=1s -retry-cap=1h`. Use DATABASE_URL instead of passing -database-url on the command line. Operational endpoints remain available when -api=false. At least one component must run.

## Architecture and failure handling

```mermaid
flowchart LR
  Clients --> API --> PG[(PostgreSQL)]
  Schedulers -->|tick, job and next time in one transaction| PG
  Workers -->|claim, renew, reclaim| PG
  Workers --> Handlers --> Receivers
  Prometheus --> API
```

```mermaid
stateDiagram-v2
  [*] --> queued
  queued --> running: due and claimed
  running --> succeeded: live completion
  running --> failed: error, panic, deadline or expiry
  failed --> running: due and claimed
  running --> dead: exhausted
  dead --> queued: manual retry
  running --> queued: drain expired
```

Each slot claims one due row with FOR UPDATE SKIP LOCKED, ordered by descending priority then run time and ID. PostgreSQL increments generation and sets expiry. Heartbeats run every third of the lease. Each guarded mutation checks running state, ID, generation and database time. A failed renewal cancels the handler. Expiry counts as a failure with immediate eligibility unless exhausted. Handler failures use equal jitter between half and all of min(cap, base × 2^prior failures). Database errors back off with jitter up to 10 seconds. SIGINT and SIGTERM stop polling, allow handlers to drain, then cancel and release unfinished leases. An unreachable database leaves them for reclamation.

Schedulers lock one due row and advance from the previous tick, catching up missed minutes. A unique schedule ID and tick timestamp suppress repeated insertions. Job counts and oldest due lag are database-wide gauges. Duration histograms and retry, death and reclaim counters are per process.

## Testing

Run `make test` for unit tests and `go vet -tags integration ./...` for static checks. The smoke and integration targets require the PostgreSQL image from the quick start.

Use `make e2e` for the SIGKILL, paused owner, outage and race drills. It stops and starts only its own disposable container. On a host with severe disk contention, `FIXTURE_TMPFS=1 make e2e` uses temporary RAM storage and restarts PostgreSQL inside the container. This tests database process recovery without measuring disk durability.

## Results

Measured on Linux amd64, Intel Core i5-6300U at 2.40 GHz, Go 1.25.5, GOMAXPROCS=2 and PostgreSQL 16. With `FIXTURE_TMPFS=1 make e2e`, the race run recorded 1,000 successful jobs in 1,000 calls, five concurrently active handlers and 0.710946 seconds of lag at 510 successes.

| Command | Jobs/s | Median | p95 |
|---|---:|---:|---:|
| [make bench](docs/evidence/bench.log) | 6.746 | 83,867 ms | 151,433 ms |
| [FIXTURE_TMPFS=1 make bench](docs/evidence/bench-tmpfs.log) | 1,240 | 433.8 ms | 768.8 ms |

The disk run experienced heavy I/O contention. A separate [one-second lease drill](docs/evidence/heartbeat-disk.log) on this host required a reclaim before shutdown. Choose a lease that covers database latency and scheduling pauses. Treat its wall-clock latency values as approximate. The reported p95 exceeds the Go benchmark timer's 148.23 seconds for the batch. Latency uses PostgreSQL and Go wall timestamps, while Go times throughput with a monotonic clock. RAM-backed figures exclude disk durability costs. See [benchmark output](docs/evidence/bench.log) from `make bench` and [acceptance output](docs/evidence/e2e.log) from `FIXTURE_TMPFS=1 make e2e`. The benchmark inserts 1,000 jobs in one statement and drains them through five slots. Throughput includes submission and completion polling. Latencies measure creation to handler entry, including queue time.

## Limitations

No exactly-once execution guarantee, UI, workflow DAGs, alternate databases or priority hierarchy beyond the integer column.
