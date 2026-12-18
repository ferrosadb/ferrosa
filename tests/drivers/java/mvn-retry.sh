#!/usr/bin/env bash
# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# mvn-retry.sh — run one Maven command, retrying a failed fetch from Maven Central.
#
# Usage: mvn-retry.sh <mvn arguments...>
#
# The java-tests image resolves its plugins and dependencies from Maven Central
# while it builds. One failed metadata download used to fail the whole Driver
# Smoke job after five minutes as "No plugin found for prefix 'dependency'"
# (PR #711, job 145879875431, t_ad5a827d), which reads like a broken pom.
#
# This runs `mvn -B <args>` up to MVN_ATTEMPTS times (default 3), waiting
# MVN_RETRY_DELAY seconds (default 10, doubling) between attempts, and logs each
# retry. When every attempt fails it exits non-zero with a line that names the
# failure as a Maven Central fetch failure, followed by the tail of the last
# attempt's output. A Maven error that is not a fetch failure is not retried.

set -euo pipefail

if [ "$#" -eq 0 ]; then
    echo "mvn-retry.sh: no Maven arguments given" >&2
    exit 2
fi

attempts="${MVN_ATTEMPTS:-3}"
delay="${MVN_RETRY_DELAY:-10}"
log="$(mktemp)"
trap 'rm -f "$log"' EXIT

# Output that means a download failed, not that the build is wrong.
fetch_failure='Could not transfer|Could not resolve|Failed to read artifact descriptor|No plugin found for prefix|Connection reset|Connect timed out|Read timed out|Remote host terminated|status code: 5[0-9][0-9]|Network is unreachable|UnknownHostException'

for attempt in $(seq 1 "$attempts"); do
    if mvn -B "$@" >"$log" 2>&1; then
        cat "$log"
        if [ "$attempt" -gt 1 ]; then
            echo "mvn-retry.sh: 'mvn $*' succeeded on attempt $attempt of $attempts"
        fi
        exit 0
    fi
    if ! grep -Eq "$fetch_failure" "$log"; then
        cat "$log"
        echo "mvn-retry.sh: 'mvn $*' failed on attempt $attempt with an error that is not a fetch failure; not retrying" >&2
        exit 1
    fi
    if [ "$attempt" -lt "$attempts" ]; then
        echo "mvn-retry.sh: Maven Central fetch failed on attempt $attempt of $attempts for 'mvn $*'; retrying in ${delay}s" >&2
        grep -E "$fetch_failure" "$log" | head -3 >&2
        sleep "$delay"
        delay=$((delay * 2))
    fi
done

echo "mvn-retry.sh: FETCH FAILURE: Maven Central fetch failed on all $attempts attempts for 'mvn $*'. This is a network or repository failure, not a test failure. Last attempt's output:" >&2
tail -40 "$log" >&2
exit 1
