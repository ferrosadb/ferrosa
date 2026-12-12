#!/usr/bin/env bash
# DT-101 repro: does a burst of failed ferrosa_user logins (what memory does
# while the node still holds the seeded password) make the post-ALTER login fail?
# usage: repro.sh <ferrosa-binary> <case: clean|burst|paced> <port-base>
# paced = five failures spaced past each backoff, then ALTER, then the new
# password: refused for the whole lockout before the fix, accepted after it.
# Needs python3 with cassandra-driver. Uses throwaway credentials only.
set -euo pipefail
BIN="$1"; CASE="$2"; BASE="$3"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/alter-role-throttle-$CASE-XXXX")"
cat > "$WORK/ferrosa.toml" <<EOF
[storage]
data_dir = "$WORK/data"
object_store = "file://$WORK/data/object-store"
[cluster]
mode = "standalone"
[cql]
bind = "127.0.0.1:$BASE"
auth_enabled = true
[graph]
bind = "127.0.0.1:$((BASE+1))"
bolt_port = $((BASE+2))
[sparql]
bind = "127.0.0.1:$((BASE+3))"
[internode]
bind = "127.0.0.1:$((BASE+4))"
[postgres]
bind = "127.0.0.1:$((BASE+5))"
[flight]
bind = "127.0.0.1:$((BASE+6))"
[web]
bind = "127.0.0.1:$((BASE+7))"
EOF
export FERROSA_SEED_ADMIN_PASSWORD="admin-pw-dt101"   # throwaway test credential
export FERROSA_AUTH_ENABLED=1
FERROSA_CONFIG="$WORK/ferrosa.toml" "$BIN" >"$WORK/node.log" 2>&1 &
NODE=$!
trap 'kill $NODE 2>/dev/null || true' EXIT
for _ in $(seq 1 120); do
  python3 - "$BASE" <<'PY' && break || sleep 0.5
import socket,sys; s=socket.socket(); s.settimeout(0.5); s.connect(("127.0.0.1",int(sys.argv[1])))
PY
done
sleep 2
python3 "$(dirname "$0")/probe.py" "$BASE" "$CASE"
echo "graph port $((BASE+1)):"; curl -s -o /dev/null -w '%{http_code}\n' "http://127.0.0.1:$((BASE+1))/graph/health" || true
