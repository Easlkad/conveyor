#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose up -d --wait
docker run --rm --init --network host \
  -v "$PWD:/workspace" \
  -v conveyor_go_mod:/go/pkg/mod \
  -v conveyor_go_build:/root/.cache/go-build \
  -w /workspace \
  -e "DATABASE_URL=postgres://conveyor:conveyor@127.0.0.1:${CONVEYOR_POSTGRES_PORT:-55432}/conveyor?sslmode=disable" \
  golang:1.27.2 \
  bash -c 'go build -buildvcs=false -o /tmp/conveyor-benchmark ./examples/benchmark && exec /tmp/conveyor-benchmark "$@"' bash "$@"
