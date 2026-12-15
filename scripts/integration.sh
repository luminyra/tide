#!/bin/sh
# Run the SQL store suites against a disposable PostgreSQL server.
set -eu
pg=
cleanup() {
    if [ -n "$pg" ]; then docker rm -fv "$pg" >/dev/null; fi
}
trap cleanup EXIT
pg=$(docker run -d --rm -e POSTGRES_PASSWORD=test -e POSTGRES_DB=tide -p 127.0.0.1::5432 postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328)
pg_host=$(docker port "$pg" 5432/tcp)
attempts=90
until docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -d tide >/dev/null 2>&1; do
    attempts=$((attempts-1))
    if [ "$attempts" -eq 0 ]; then docker logs "$pg"; exit 1; fi
    sleep 1
done
export POSTGRES_DSN="postgres://postgres:test@$pg_host/tide?sslmode=disable"
cd "$(dirname "$0")/../integration"
GOWORK=off go test -race -count=1 -tags=integration -v "$@" ./...
