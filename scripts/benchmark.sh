#!/bin/sh
set -eu
cd -- "$(dirname -- "$0")/.."
overlay_file=$(mktemp)
trap 'rm -f "$overlay_file"' EXIT
python3 scripts/test_overlay.py "$overlay_file"
go test -overlay "$overlay_file" -run '^$' -bench 'BenchmarkSession(FrameEncoding|InteractiveEncoding|Transfer)' -benchmem ./src/relaytor "$@"
