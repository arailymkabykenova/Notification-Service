#!/bin/bash
# SIS #3 helper. Every step is one command, so the experiment can be repeated exactly.
#
#   ./sis3.sh up                    start primary + replica (+ pgbouncer) in Docker
#   ./sis3.sh schema                (re)create the naive tables            -> db/01_schema.sql
#   ./sis3.sh seed                  fill them with ~10M rows                -> db/02_seed.sql
#   ./sis3.sh explain <name>        save query plans to results/sis3/explain-<name>.txt
#   ./sis3.sh bench <name> [opts]   run the Java benchmark, append to results/sis3/benchmark.md
#   ./sis3.sh indexes               add indexes                             -> db/03_indexes.sql
#   ./sis3.sh partition             partition scheduled_notification by day -> db/04_partitioning.sql
#   ./sis3.sh retention             DELETE vs DROP PARTITION timing         -> db/05_retention.sql
#   ./sis3.sh lag                   replication state and lag
#   ./sis3.sh psql                  interactive psql on the primary
#   ./sis3.sh all                   the whole experiment, BEFORE -> AFTER, one step at a time
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p results/sis3

# Data size. 1,000,000 users ~ 1.3 GB in the DB (x2 with the replica). On a laptop with 8 GB RAM
# that is fine; if the machine struggles, run e.g.  USERS=500000 ./sis3.sh all
USERS=${USERS:-1000000}
PSQL=(docker compose exec -T pg-primary psql -U app -d notifications -v ON_ERROR_STOP=1 -v users="$USERS")

sql()   { "${PSQL[@]}" -f "/db/$1"; }
plans() { "${PSQL[@]}" -f /db/explain.sql > "results/sis3/explain-$1.txt" 2>&1
          echo "plans -> results/sis3/explain-$1.txt"
          grep -E '^===|Scan|Execution Time' "results/sis3/explain-$1.txt" || true; }
bench() { local name=$1; shift
          mvn -q compile exec:java -Dexec.mainClass=kz.highload.notification.db.DbBenchmark \
              -Dexec.args="--label=$name --users=$USERS $*"; }

case "${1:-help}" in
  up)        docker compose up -d
             echo "waiting for the replica..."; sleep 5; docker compose ps ;;
  schema)    sql 01_schema.sql ;;
  seed)      sql 02_seed.sql ;;
  explain)   plans "${2:?name}" ;;
  bench)     shift; bench "$@" ;;
  indexes)   sql 03_indexes.sql ;;
  partition) sql 04_partitioning.sql ;;
  retention) sql 05_retention.sql | tee results/sis3/retention.txt ;;
  lag)       "${PSQL[@]}" -c "SELECT client_addr, state, write_lag, flush_lag, replay_lag FROM pg_stat_replication" ;;
  psql)      docker compose exec pg-primary psql -U app -d notifications ;;
  all)
    sql 01_schema.sql && sql 02_seed.sql
    plans 0-baseline
    bench 0-baseline   --pooled=false --reads=primary      # naive schema, new connection per query
    sql 03_indexes.sql
    plans 1-indexes
    bench 1-indexes    --pooled=false --reads=primary      # + indexes
    bench 2-pool-4     --pooled=true --pool-size=4  --reads=primary
    bench 2-pool-10    --pooled=true --pool-size=10 --reads=primary   # + HikariCP (and a size sweep)
    bench 2-pool-32    --pooled=true --pool-size=32 --reads=primary
    bench 3-replica    --pooled=true --pool-size=10 --reads=replica   # + look-ups on the replica
    plans 3-before-partitioning
    sql 04_partitioning.sql
    plans 4-partitioned
    bench 4-partitioned --pooled=true --pool-size=10 --reads=replica  # + partitioned scheduled_notification
    sql 05_retention.sql | tee results/sis3/retention.txt
    echo "done: results/sis3/benchmark.md and results/sis3/explain-*.txt" ;;
  *) sed -n '2,15p' "$0" ;;
esac
