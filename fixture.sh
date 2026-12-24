#!/usr/bin/env bash
set -euo pipefail
export POSTGRES_PASSWORD
POSTGRES_PASSWORD=$(openssl rand -hex 24)
port=$((20000 + RANDOM))
args=(--pull=never -d -e POSTGRES_PASSWORD -p "127.0.0.1:$port:5432" --label job-runner.fixture=true)
if [[ ${FIXTURE_TMPFS:-0} = 1 ]]; then
    # Keep the mount alive across a real postmaster stop and start.
    args+=(--tmpfs /var/lib/postgresql/data postgres:16 bash -c 'docker-entrypoint.sh postgres & wait; exec sleep infinity')
else
    args+=(postgres:16)
fi
FIXTURE_ID=$(docker run "${args[@]}")
trap 'docker rm -fv "$FIXTURE_ID" >/dev/null' EXIT
export FIXTURE_ID RUNNER_FIXTURE="postgres://postgres:$POSTGRES_PASSWORD@127.0.0.1:$port/postgres?sslmode=disable&connect_timeout=30"
for i in {1..600}; do
    if docker exec "$FIXTURE_ID" pg_isready -h 127.0.0.1 -U postgres >/dev/null; then
        case "$1" in
            e2e) go test -race -tags integration -count=1 -timeout=30m -parallel=1 -v ./... ;;
            bench) go test -tags integration -run '^$' -bench . -benchtime=1000x -count=1 ./... ;;
            run) DATABASE_URL="$RUNNER_FIXTURE" ./job-runner serve ;;
            smoke)
                DATABASE_URL="$RUNNER_FIXTURE" ./job-runner serve -addr 127.0.0.1:18080 &
                pid=$!
                trap 'kill -TERM "$pid" 2>/dev/null || true; docker rm -fv "$FIXTURE_ID" >/dev/null' EXIT
                curl -fsS --retry 45 --retry-connrefused --retry-delay 1 http://127.0.0.1:18080/readyz
                curl -fsS http://127.0.0.1:18080/metrics | grep '^jobrunner_jobs'
                kill -TERM "$pid"
                wait "$pid"
                ;;
            *) exit 2 ;;
        esac
        exit 0
    fi
    sleep 1
done
echo "PostgreSQL readiness timed out" >&2
exit 1
