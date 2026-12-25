#!/usr/bin/env bash
# Run the engine on a small Kubernetes cluster on this computer, with the same
# manifests the team used on the class cluster (k8s/, tekton/, spark/*.yaml).
#
# Needs kind, kubectl, and Docker or Podman with about 8 GB of memory.
#
#   local/kubernetes.sh up       # create the cluster and run the engine once
#   local/kubernetes.sh deploy   # only the second half: fill an existing cluster
#   local/kubernetes.sh status   # what is running, and the latest decisions
#   local/kubernetes.sh down     # delete the cluster
#
# After "up", the CronJobs keep the engine going every hour, as they did in
# class. It uses its own kubeconfig file, so your other clusters are untouched.
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=epidemic-engine
TEKTON=https://infra.tekton.dev/tekton-releases/pipeline/previous/v1.15.3/release.yaml
export KUBECONFIG="${ENGINE_KUBECONFIG:-local/kubeconfig}"
export MSYS_NO_PATHCONV=1  # Git Bash on Windows: leave /paths alone

if command -v docker > /dev/null; then
  TOOL=docker
else
  TOOL=podman
  export KIND_EXPERIMENTAL_PROVIDER=podman
fi

step() { printf '\n== %s\n' "$1"; }

psql() {
  kubectl exec -i postgres-0 -- sh -c 'psql -v ON_ERROR_STOP=1 -q -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
}

# The class cluster started Spark Jobs suspended and a queue released them one
# at a time. There is no queue here, so the Jobs start right away.
unqueued() { sed 's/suspend: true/suspend: false/' "$1"; }

# Wait until a Job completes; stop with its log if it fails.
wait_job() {
  for _ in $(seq 1 150); do
    case "$(kubectl get job "$1" -o jsonpath='{.status.conditions[*].type}')" in
      *Complete*) echo "$1 finished"; return ;;
      *Failed*) kubectl logs "job/$1" --tail=40; echo "$1 failed" >&2; exit 1 ;;
    esac
    sleep 4
  done
  echo "$1 took too long" >&2; exit 1
}

create() {
  step "Create the cluster"
  kind create cluster --name "$CLUSTER" --wait 120s
  if [ "$TOOL" = podman ]; then
    # Podman allows 2,048 threads per container, and the whole cluster is one
    # container. Spark needs more, or it hangs.
    podman update --pids-limit=-1 "$CLUSTER-control-plane" > /dev/null
  fi

  step "Build the images and load them into the cluster"
  images=()
  for name in app spark backup; do
    image="docker.io/library/epidemic-engine-$name:local"
    [ "$name" = app ] && image="docker.io/library/epidemic-engine:local"
    "$TOOL" build -q -f "$name/Containerfile" -t "$image" .
    images+=("$image")
  done
  "$TOOL" save $([ "$TOOL" = podman ] && echo -m) -o local/images.tar "${images[@]}"
  kind load image-archive local/images.tar --name "$CLUSTER"
  rm -f local/images.tar
}

deploy() {
  step "Install Tekton, the pipeline runner"
  kubectl apply -f "$TEKTON" > /dev/null
  kubectl -n tekton-pipelines wait --for=condition=Available deployment --all --timeout=300s

  step "Start Kafka, PostgreSQL and Redis"
  kubectl create secret generic postgres-credentials --from-literal=POSTGRES_USER=engine \
    --from-literal=POSTGRES_DB=engine --from-literal=POSTGRES_PASSWORD="$(openssl rand -hex 16)"
  kubectl create secret generic redis-credentials \
    --from-literal=REDIS_PASSWORD="$(openssl rand -hex 16)"
  kubectl apply -f local/kafka.yaml -f local/service-account.yaml \
    -f k8s/postgres.yaml -f k8s/redis.yaml
  kubectl rollout status statefulset/postgres --timeout=300s
  kubectl rollout status statefulset/redis --timeout=300s
  kubectl wait --for=condition=Ready pod/kafka-local --timeout=300s
  psql < k8s/schema.sql

  step "Create the topics and send simulated events"
  kubectl create configmap demo-feed --from-file=demo/feed.py
  kubectl apply -f local/feed-job.yaml
  wait_job demo-feed
  kubectl logs job/demo-feed | grep -E "^(history|live|statuses)"

  step "Run the Tekton pipeline: validate, then route and enrich"
  kubectl apply -f tekton/validate-task.yaml -f tekton/route-enrich-task.yaml \
    -f tekton/pipeline.yaml
  run="$(kubectl create -f tekton/pipelinerun.yaml -o name)"
  kubectl wait --for=condition=Succeeded "$run" --timeout=300s
  kubectl get taskruns

  step "Spark: build features and train a model"
  job="$(unqueued spark/features-backfill-job.yaml | kubectl create -f - -o name)"
  wait_job "${job#*/}"
  unqueued spark/train-cronjob.yaml | kubectl apply -f -
  kubectl create job train-first --from=cronjob/phase3-train
  wait_job train-first

  step "Promote the model and start the inference service"
  kubectl apply -f k8s/promote-cronjob.yaml
  kubectl create job promote-first --from=cronjob/phase4-promote
  wait_job promote-first
  kubectl apply -f k8s/inference.yaml
  kubectl rollout status deployment/inference --timeout=120s

  step "Schedule the rest: everything now runs every hour or every day"
  for file in spark/features-cronjob.yaml spark/analytics-cronjob.yaml; do
    unqueued "$file" | kubectl apply -f -
  done
  kubectl apply -f k8s/pipeline-cronjob.yaml -f k8s/monitor-cronjob.yaml \
    -f k8s/lag-check-cronjob.yaml -f k8s/backup-cronjob.yaml
  sleep 20
  status
}

status() {
  step "Pods"
  kubectl get pods
  step "Schedules"
  kubectl get cronjobs
  step "Latest decision for each city"
  psql <<'SQL'
SELECT DISTINCT ON (region) region, hour, decision,
       round(greatest(p_low, p_watch, p_alert)::numeric, 2) AS confidence
FROM decisions ORDER BY region, hour DESC;
SQL
}

# Some Podman setups on Windows cannot reach the cluster's port. Then do the
# same work from inside the cluster's own container, which has kubectl too.
run() {
  if kubectl get nodes > /dev/null 2>&1; then
    "$1"
  else
    echo "Cannot reach the cluster from here, so working from inside it."
    node="$CLUSTER-control-plane"
    tar -cf - demo/feed.py k8s local/*.yaml local/kubernetes.sh spark tekton |
      "$TOOL" exec -i "$node" sh -c 'rm -rf /repo && mkdir /repo && tar -xf - -C /repo'
    "$TOOL" exec -e ENGINE_KUBECONFIG=/etc/kubernetes/admin.conf "$node" \
      bash /repo/local/kubernetes.sh "$1"
  fi
}

case "${1:-}" in
  up) create; run deploy ;;
  deploy) run deploy ;;
  status) run status ;;
  down) kind delete cluster --name "$CLUSTER"; rm -f local/kubeconfig ;;
  *) sed -n '2,14p' "$0"; exit 2 ;;
esac
