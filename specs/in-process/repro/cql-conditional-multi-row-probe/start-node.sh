#!/bin/sh
# Throwaway 3-node Ferrosa cluster for trust-store Accord probes. Never the live nodes.
# usage: start-node.sh <n in 1..3>  ->  CQL port 196n0, internode 196n1
set -eu
n=$1; base=$((19640 + n * 10)); here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$here/n$n"
export FERROSA_CONFIG="$here/none.toml" FERROSA_HOST_ID="7c7c7c7c-0000-0000-0000-00000000000$n"
export FERROSA_INTERNODE_BIND="127.0.0.1:$((base+1))" FERROSA_INTERNODE_BROADCAST="127.0.0.1:$((base+1))"
[ "$n" = 1 ] || export FERROSA_SEED="127.0.0.1:19651"
export FERROSA_CQL_BIND="127.0.0.1:$base" FERROSA_WEB_BIND="127.0.0.1:$((base+2))" FERROSA_GRAPH_BIND="127.0.0.1:$((base+3))"
export FERROSA_GRAPH_ENABLED=true FERROSA_BOLT_PORT=$((base+4)) FERROSA_POSTGRES_BIND="127.0.0.1:$((base+5))"
export FERROSA_FLIGHT_ENABLED=false FERROSA_SPARQL_ENABLED=false
export FERROSA_CLUSTER_NAME=tc-throwaway FERROSA_DATA_DIR="$here/n$n" FERROSA_AUTH_DISABLED=true
exec "$HOME/.ferrosa/bin/ferrosa-v2026.12.01.0056"
