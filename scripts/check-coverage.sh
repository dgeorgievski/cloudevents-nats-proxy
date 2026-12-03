#!/usr/bin/env bash
# check-coverage.sh <coverprofile> <threshold-percent>
#
# Reads the total statement-coverage line produced by
#   go tool cover -func=<coverprofile>
# and exits 1 when that total is below <threshold-percent>.
#
# Dependency-free (bash + go tool cover, which ships with the toolchain).
set -euo pipefail

if [ "$#" -lt 2 ]; then
    echo "usage: $0 <coverprofile> <threshold-percent>" >&2
    exit 2
fi

profile="$1"
threshold="$2"

total=$(go tool cover -func="$profile" | awk '/^total:/ { print $NF }' | tr -d '%')

if [ -z "$total" ]; then
    echo "error: could not parse a total coverage line from 'go tool cover -func=$profile'" >&2
    exit 2
fi

if awk -v t="$total" -v th="$threshold" 'BEGIN { exit !(t+0 >= th+0) }'; then
    echo "coverage gate OK: total ${total}% >= threshold ${threshold}%"
else
    echo "coverage gate FAILED: total ${total}% < threshold ${threshold}%" >&2
    exit 1
fi
