#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

temporal server start-dev --headless --port 7233 \
	--dynamic-config-value 'history.timerProcessorMaxTimeShift="1ms"' &
server_pid=$!
trap 'kill "$server_pid"' EXIT

# wait for server to be ready (best-effort)
for _ in 1 2 3 4 5; do
	temporal operator cluster health --address localhost:7233 >/dev/null 2>&1 && break
	sleep 1
done

rm -rf .histories
REPLAY_SUITE_TEMPORAL_SERVER_HOSTPORT=localhost:7233 \
REPLAY_SUITE_HISTORIES_DIR="$(pwd)" go test -count=1 -skip TestReplay ./...
go test -count=1 -v -run TestReplay .
