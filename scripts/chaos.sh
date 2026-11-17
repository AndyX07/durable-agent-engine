#!/usr/bin/env bash
# Runs the chaos suite in a Linux Go container on the Compose network. It needs
# postgres, rabbitmq and redis from deploy/docker-compose.yml running; it uses
# its own database, vhost and Redis DB, so the dev stack can stay up.
#
#   scripts/chaos.sh                      # every scenario
#   scripts/chaos.sh -run 'TestS1|TestS9' # a subset
#
# On Windows PowerShell, use scripts\chaos.ps1 instead; it takes the same arguments.
set -euo pipefail
cd "$(dirname "$0")/.."
root="$(pwd -W 2>/dev/null || pwd)" # Windows path under Git Bash
export MSYS_NO_PATHCONV=1
docker run --rm --network dae_default \
  -v "$root:/src" -w /src \
  -v dae-gomod:/go/pkg/mod -v dae-gocache:/root/.cache/go-build \
  -e CHAOS_POSTGRES_URL='postgres://dae:dae@postgres:5432/dae?sslmode=disable' \
  -e CHAOS_RABBITMQ_URL='amqp://guest:guest@rabbitmq:5672/' \
  -e CHAOS_RABBITMQ_API='http://guest:guest@rabbitmq:15672' \
  -e CHAOS_REDIS_URL='redis://redis:6379/15' \
  golang:1.25 go test -tags chaos -count=1 -timeout 20m -v "$@" ./internal/chaos/
