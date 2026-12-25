#!/usr/bin/env bash
# Print the number of events in each team topic, then every consumer group's
# committed offsets and lag.
#
# Usage, from the repository root, with kubectl pointed at the course cluster
# or at a local Kind cluster running local/kafka.yaml:
#   scripts/topic_counts.sh
#
# The Kafka tools run in a short-lived pod of their own, because
# running them inside the Kafka pod can use up its 1 GiB of memory.
#
# A topic's count is the sum of its partitions' end offsets. That equals the
# number of events in it, because our topics never delete or compact data and
# the pipeline does not use Kafka transactions.
set -euo pipefail

TEAM="${TEAM:-team02}"
BOOTSTRAP="kafka-${TEAM}-kafka-bootstrap:9092"
TOOLS_IMAGE="quay.io/strimzi/kafka:0.51.0-kafka-4.2.0"

TOPICS="raw valid quarantine general_health_report clinic_visit \
emergency_incident vaccination symptom_report hospital_admission"

kubectl run "kafka-tools-counts-$$" --rm -i --quiet --restart=Never \
  --image="$TOOLS_IMAGE" --env=KAFKA_HEAP_OPTS=-Xmx256m \
  --command -- sh -c '
  bin=/opt/kafka/bin
  printf "%-42s %s\n" TOPIC EVENTS
  for t in '"$TOPICS"'; do
    topic="events.'"$TEAM"'.$t"
    count=$($bin/kafka-get-offsets.sh --bootstrap-server '"$BOOTSTRAP"' \
      --topic "$topic" | awk -F: "{ s += \$3 } END { print s + 0 }")
    printf "%-42s %s\n" "$topic" "$count"
  done
  echo
  echo "CONSUMER GROUPS"
  $bin/kafka-consumer-groups.sh --bootstrap-server '"$BOOTSTRAP"' \
    --describe --all-groups 2>/dev/null || echo "(no consumer groups yet)"
'
