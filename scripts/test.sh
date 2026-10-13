#!/usr/bin/env bash
# Shared by CI and the WSL Docker verifier. Skips are not acceptable here.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${DATABASE_URL:?Set DATABASE_URL for real Postgres integration tests}"
report_file="$(mktemp)"
trap 'rm -f "$report_file"' EXIT
go vet ./...
if ! go test -race -count=1 -json ./... > "$report_file"; then
  cat "$report_file"
  exit 1
fi
go run ./scripts/check-tests < "$report_file"
