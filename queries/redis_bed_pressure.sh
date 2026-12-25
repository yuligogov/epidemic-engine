#!/usr/bin/env bash
# Bed-pressure question from docs/architecture.md (analytic 3, Redis):
# "Which regions have the fewest available beds right now?"
#
# The sorted set bed_pressure ranks regions by min_beds in their latest hour,
# lowest first, so the first entry is the region under the most pressure.
# Then the region:<name> hash shows that region's current state.
#
# Usage, from the repository root, with kubectl pointed at the cluster:
#   queries/redis_bed_pressure.sh
set -euo pipefail

echo "== Regions by fewest available beds (latest hour), lowest first"
kubectl exec redis-0 -- redis-cli ZRANGE bed_pressure 0 -1 WITHSCORES

top="$(kubectl exec redis-0 -- redis-cli ZRANGE bed_pressure 0 0)"
echo
echo "== Current state of the region under the most pressure: ${top}"
kubectl exec redis-0 -- redis-cli HGETALL "region:${top}"
