#!/bin/bash
# SIS #4 helper: every step of the deployment and of the experiments is one command.
#
#   ./sis4.sh check                 tools and the Kubernetes node are there
#   ./sis4.sh db                    PostgreSQL ready: reuse the SIS #3 database or create + seed one, add SIS #4 tables
#   ./sis4.sh build                 compile + container image sis4-notification:1.0
#   ./sis4.sh metrics-server        install metrics-server (CPU metrics for the HPA and `kubectl top`)
#   ./sis4.sh deploy                apply k8s/ (namespace, config, redis, kafka, api, worker, HPA) and wait
#   ./sis4.sh status                pods, HPAs, CPU/memory per pod
#   ./sis4.sh fixed [N]             experiment set-up: HPAs removed, N api pods (default 1) and 1 worker
#   ./sis4.sh hpa                   experiment set-up: HPAs on, start from 1 api + 1 worker pod
#   ./sis4.sh cache on|off          switch the preference cache (restarts the workers)
#   ./sis4.sh provider-fail RATE    share of failing provider calls, e.g. 1.0 = provider outage, 0.02 = normal
#   ./sis4.sh load NAME [PEAK] [HOLD]   k6 load test + timeline of pods/HPA + metrics -> results/sis4/NAME-*
#   ./sis4.sh metrics               /metrics of every api and worker pod
#   ./sis4.sh down                  delete everything of SIS #4 from the cluster
set -euo pipefail
cd "$(dirname "$0")"
NS=sis4
OUT=results/sis4
mkdir -p "$OUT"

pg_container() { docker ps --filter "publish=5432" --format '{{.Names}}' | head -1; }
psql_pg() { docker exec -i "$(pg_container)" psql -U app -d notifications -v ON_ERROR_STOP=1 "$@"; }

pods_of() { kubectl -n $NS get pods -l "app=$1" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}'; }
metrics_of() { kubectl get --raw "/api/v1/namespaces/$NS/pods/$1:8081/proxy/metrics" 2>/dev/null || echo "(no metrics)"; }

# Clean start for an experiment: a new Kafka pod has empty topics (no backlog left over from the previous run),
# and restarted api/worker pods start with zeroed counters.
fresh_start() {
  kubectl -n $NS rollout restart deployment/kafka
  kubectl -n $NS rollout status deployment/kafka --timeout=180s
  kubectl -n $NS rollout restart deployment/notification-api deployment/notification-worker
  kubectl -n $NS rollout status deployment/notification-api --timeout=240s
  kubectl -n $NS rollout status deployment/notification-worker --timeout=240s
  sleep 10   # consumers join the group and get their partitions
}

case "${1:-help}" in
  check)
    docker version --format 'docker {{.Server.Version}}'
    kubectl version --client | head -1
    mvn -v | head -1
    kubectl get nodes ;;

  db)
    if [ -z "$(pg_container)" ]; then
      echo "no PostgreSQL on :5432 -> starting primary + replica and seeding (SIS #3 scripts)"
      docker compose up -d pg-primary pg-replica
      sleep 8
      ./sis3.sh schema && ./sis3.sh seed && ./sis3.sh indexes
    else
      echo "reusing PostgreSQL container $(pg_container) (data from SIS #3)"
    fi
    psql_pg < db/06_sis4_schema.sql
    psql_pg -tc "SELECT 'preference rows: ' || count(*) FROM preference" ;;

  build)
    mvn -q -DskipTests compile dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/lib
    docker build -t sis4-notification:1.0 . ;;

  metrics-server)
    kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
    # Docker Desktop's kubelet has a self-signed certificate: let metrics-server accept it
    kubectl -n kube-system patch deployment metrics-server --type=json \
      -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' || true
    kubectl -n kube-system rollout status deployment metrics-server --timeout=180s
    echo "wait ~30 s, then: kubectl top nodes" ;;

  deploy)
    kubectl apply -f k8s/
    kubectl -n $NS rollout status deployment/redis --timeout=180s
    kubectl -n $NS rollout status deployment/kafka --timeout=180s
    kubectl -n $NS rollout status deployment/notification-api --timeout=240s
    kubectl -n $NS rollout status deployment/notification-worker --timeout=240s
    kubectl -n $NS get pods,svc,hpa ;;

  status)
    kubectl -n $NS get pods -o wide
    kubectl -n $NS get hpa 2>/dev/null || true
    kubectl -n $NS top pods 2>/dev/null || echo "(kubectl top needs metrics-server)" ;;

  fixed)
    kubectl -n $NS delete hpa --all --ignore-not-found
    kubectl -n $NS scale deployment notification-api --replicas="${2:-1}"
    kubectl -n $NS scale deployment notification-worker --replicas=1
    fresh_start ;;

  hpa)
    kubectl -n $NS scale deployment notification-api --replicas=1
    kubectl -n $NS scale deployment notification-worker --replicas=1
    kubectl apply -f k8s/40-hpa.yaml
    fresh_start
    kubectl -n $NS get hpa ;;

  cache)
    value=$([ "${2:-on}" = "off" ] && echo false || echo true)
    kubectl -n $NS patch configmap app-config --type merge -p "{\"data\":{\"CACHE_ENABLED\":\"$value\"}}"
    fresh_start ;;

  provider-fail)
    kubectl -n $NS patch configmap app-config --type merge -p "{\"data\":{\"PROVIDER_FAILURE_RATE\":\"${2:?rate}\"}}"
    fresh_start ;;

  load)
    name=${2:?name}; peak=${3:-400}; hold=${4:-90s}
    started=$(psql_pg -tAc "SELECT now()")
    # timeline: every 5 s the HPA decision and CPU/memory of every pod
    # + PostgreSQL side: container CPU, what active queries are waiting on, total commits (rate = difference)
    ( while true; do echo "--- $(date +%T)"; kubectl -n $NS get hpa --no-headers 2>/dev/null;
        kubectl -n $NS top pods --no-headers 2>/dev/null;
        docker stats --no-stream --format 'pg {{.Name}} cpu={{.CPUPerc}} mem={{.MemUsage}}' \
          $(docker ps --format '{{.Names}}' | grep pg-) 2>/dev/null;
        echo "pg active: $(psql_pg -tAc "SELECT string_agg(w || '=' || n, ' ') FROM (SELECT coalesce(wait_event_type || ':' || wait_event, 'on-CPU') AS w, count(*) AS n FROM pg_stat_activity WHERE state = 'active' AND backend_type = 'client backend' GROUP BY 1) t" 2>/dev/null)";
        echo "pg commits: $(psql_pg -tAc "SELECT xact_commit FROM pg_stat_database WHERE datname = 'notifications'" 2>/dev/null)";
        sleep 5; done ) > "$OUT/$name-timeline.txt" 2>&1 &
    watcher=$!
    trap 'kill $watcher 2>/dev/null || true' EXIT
    docker run --rm -i -v "$PWD/$OUT:/out" grafana/k6 run \
      -e BASE_URL=http://host.docker.internal:30080 -e PEAK="$peak" -e HOLD="$hold" \
      --summary-export="/out/k6-$name.json" - < k6/load.js | tee "$OUT/k6-$name.txt" || true
    { for p in $(pods_of notification-api) $(pods_of notification-worker); do
        echo "### $p"; metrics_of "$p"; echo; done; } > "$OUT/$name-metrics.txt"
    # Drain: how long the workers need, after the load stopped, to finish everything accepted in this run.
    # Counted in PostgreSQL, so it does not depend on pods that the HPA may remove meanwhile.
    echo "waiting for the workers to drain the backlog..."
    { echo "load stopped at $(date +%T)"
      previous=-1; still=0
      for i in $(seq 1 120); do
        left=$(psql_pg -tAc "SELECT count(*) FROM notification WHERE created_at >= '$started' AND status IN ('ACCEPTED','QUEUED')")
        echo "$(date +%T) not yet delivered: $left"
        [ "$left" = "0" ] && break
        if [ "$left" = "$previous" ]; then still=$((still + 1)); else still=0; fi
        if [ "$still" -ge 12 ]; then echo "no progress for 60 s: $left notification(s) stuck"; break; fi
        previous=$left
        sleep 5
      done
      psql_pg -c "SELECT status, count(*),
             round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at))::numeric, 2) AS p50_s,
             round(percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at))::numeric, 2) AS p95_s,
             round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at))::numeric, 2) AS p99_s
           FROM notification WHERE created_at >= '$started' GROUP BY status"
    } | tee "$OUT/$name-drain.txt"
    kill $watcher 2>/dev/null || true
    echo "results: $OUT/k6-$name.txt  $OUT/$name-timeline.txt  $OUT/$name-metrics.txt  $OUT/$name-drain.txt" ;;

  metrics)
    for p in $(pods_of notification-api) $(pods_of notification-worker); do echo "### $p"; metrics_of "$p"; echo; done ;;

  down)
    kubectl delete namespace $NS --ignore-not-found ;;

  *) sed -n '2,16p' "$0" ;;
esac
