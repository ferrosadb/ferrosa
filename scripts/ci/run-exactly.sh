#!/usr/bin/env bash
# Run a test command and require that exactly N tests passed.
#
#   scripts/ci/run-exactly.sh N cargo test ... -- --exact name...
#
# libtest reports success when a filter matches nothing, so a renamed test
# would otherwise leave its nightly job green having run nothing.
set -euo pipefail

[ $# -ge 2 ] && [[ "$1" =~ ^[1-9][0-9]*$ ]] || { echo "usage: $0 COUNT COMMAND..." >&2; exit 2; }
expected="$1"; shift
log="$(mktemp)"
trap 'rm -f "$log"' EXIT

"$@" 2>&1 | tee "$log"
passed="$(sed -nE 's/^test result: ok\. ([0-9]+) passed.*/\1/p' "$log" | awk '{ n += $1 } END { print n + 0 }')"
if [ "$passed" -ne "$expected" ]; then
    echo "::error::expected $expected tests to pass, but $passed ran: $*" >&2
    exit 1
fi
