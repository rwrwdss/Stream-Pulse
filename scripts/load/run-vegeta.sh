#!/usr/bin/env bash
set -euo pipefail

RATE="${1:-1000}"
DURATION="${2:-30s}"

vegeta_bin() {
	if command -v vegeta >/dev/null 2>&1; then
		command -v vegeta
		return
	fi

	local gobin
	gobin="$(go env GOPATH 2>/dev/null)/bin/vegeta"
	if [[ -x "$gobin" ]]; then
		echo "$gobin"
		return
	fi

	echo "vegeta not found. Install: go install github.com/tsenart/vegeta@latest" >&2
	echo "Then add to PATH: export PATH=\"\$(go env GOPATH)/bin:\$PATH\"" >&2
	exit 1
}

VEGETA="$(vegeta_bin)"

echo "Running vegeta: rate=$RATE duration=$DURATION"
OUTPUT="${3:-}"
if [[ -n "$OUTPUT" ]]; then
	mkdir -p "$(dirname "$OUTPUT")"
	"$VEGETA" attack -rate="$RATE" -duration="$DURATION" -targets=scripts/load/targets.txt | tee "$OUTPUT" | "$VEGETA" report
else
	"$VEGETA" attack -rate="$RATE" -duration="$DURATION" -targets=scripts/load/targets.txt | "$VEGETA" report
fi