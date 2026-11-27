#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

for scenario in */; do
	scenario="${scenario%/}"
	[[ -f "$scenario/v1/workflow.go" && -f "$scenario/v2/workflow.go" ]] || continue

	diff=$(cd "$scenario" && git diff --no-index --no-prefix -U1000 v1/workflow.go v2/workflow.go | tail -n +3 || true)
	readme=$(sed '/^```diff$/,$d' "$scenario/README.md")

	printf '%s\n\n```diff\n%s\n```\n' "$readme" "$diff" > "$scenario/README.md"
done
