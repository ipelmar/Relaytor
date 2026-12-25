#!/bin/sh
set -eu
project_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$project_root"
overlay_file=$(mktemp)
trap 'rm -f "$overlay_file"' EXIT
python3 scripts/test_overlay.py "$overlay_file"
go test -race -overlay "$overlay_file" ./... "$@"
go vet ./...
