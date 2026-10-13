#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --wait
# Linux toolchain includes a 64-bit C compiler for the race detector.
# Host networking reaches the WSL Docker-published Postgres loopback port.
docker run --rm --network host \
  -v "$PWD:/workspace" \
  -v conveyor_go_mod:/go/pkg/mod \
  -v conveyor_go_build:/root/.cache/go-build \
  -w /workspace \
  -e "DATABASE_URL=postgres://conveyor:conveyor@127.0.0.1:${CONVEYOR_POSTGRES_PORT:-55432}/conveyor?sslmode=disable" \
  -e CGO_ENABLED=1 \
  golang:1.27.2 \
  bash -c 'go version && go vet ./... && go test -race -count=1 -v ./... && go run ./examples/basic && go run ./examples/order && go run ./examples/monitor -check && go run ./cmd/conveyor migrate && go run ./cmd/conveyor stats'
