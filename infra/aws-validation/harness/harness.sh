#!/usr/bin/env bash
# Failover validation harness. Runs on the harness EC2 instance (see ../README.md); everything runs in Docker.
#
#   harness setup   [target]             reset: role, publication, ledger, slot, Kafka topic
#   harness workers start|stop|kill [target]
#   harness writer  start|stop [target]  one transaction per event: ledger row + outbox event, ~40/s
#   harness slots   [target]             replication slots on the target
#   harness standby-slot                 the read replica's physical slot on the instance (test 3)
#   harness check   [target]             wait until the slot confirmed everything, then compare Kafka with the ledger
#   harness logs                         worker role changes and errors, writer errors
#
# target: instance (default) | replica | cluster | cluster-reader
#
# Local dry run without AWS: set DB_HOST, MASTER_PASSWORD, SSLMODE=disable, WORK and CERTS.
set -euo pipefail

[ -f /etc/harness.env ] && . /etc/harness.env
here=$(cd "$(dirname "$(readlink -f "$0")")" && pwd)
work=${WORK:-/var/lib/harness}
certs=${CERTS:-/opt/certs}
sslmode=${SSLMODE:-verify-full}
net=harness
topic=validation.events
slot=validation_outbox
pg_image=postgres:18
kafka_image=apache/kafka:4.4.0

docker network inspect "$net" >/dev/null 2>&1 || docker network create "$net" >/dev/null

host() {
  if [ -n "${DB_HOST:-}" ]; then echo "$DB_HOST"; return; fi
  case $1 in
    instance) aws rds describe-db-instances --db-instance-identifier "$NAME" --query 'DBInstances[0].Endpoint.Address' --output text ;;
    replica) aws rds describe-db-instances --db-instance-identifier "$NAME-replica" --query 'DBInstances[0].Endpoint.Address' --output text ;;
    cluster) aws rds describe-db-clusters --db-cluster-identifier "$NAME-cluster" --query 'DBClusters[0].Endpoint' --output text ;;
    cluster-reader) aws rds describe-db-clusters --db-cluster-identifier "$NAME-cluster" --query 'DBClusters[0].ReaderEndpoint' --output text ;;
    *) echo "unknown target $1 (instance, replica, cluster, cluster-reader)" >&2; return 1 ;;
  esac
}

# The instance's password is in the stack's own secret (the replica shares it); the cluster's is RDS-managed.
master_password() {
  if [ -n "${MASTER_PASSWORD:-}" ]; then echo "$MASTER_PASSWORD"; return; fi
  local arn
  case $1 in
    cluster*)
      arn=$(aws rds describe-db-clusters --db-cluster-identifier "$NAME-cluster" --query 'DBClusters[0].MasterUserSecret.SecretArn' --output text)
      aws secretsmanager get-secret-value --secret-id "$arn" --query SecretString --output text | jq -r .password ;;
    *) aws secretsmanager get-secret-value --secret-id "$NAME-master" --query SecretString --output text ;;
  esac
}

# Keepalives and tcp_user_timeout: after a failover the old primary's address goes silent, and without them
# psql waits on the dead connection for many minutes.
conninfo() {
  echo "host=$1 dbname=validation user=$2 sslmode=$sslmode sslrootcert=/certs/global-bundle.pem connect_timeout=5" \
    "keepalives_idle=5 keepalives_interval=2 keepalives_count=3 tcp_user_timeout=10000"
}

# psql <target> <user> <password> [psql args...]. Passwords go through the environment, never argv.
run_psql() {
  local h; h=$(host "$1")
  PGPASSWORD=$3 docker run --rm -i --network "$net" -e PGPASSWORD -e PUBLISHER_PASSWORD \
    -v "$here:/harness:ro" -v "$work:/work" -v "$certs:/certs:ro" "$pg_image" \
    psql "$(conninfo "$h" "$2")" -X -q -v ON_ERROR_STOP=1 "${@:4}"
}
# The password is fetched on its own line: set -e ignores a failure inside an argument or an assignment prefix.
as_master() {
  local t=$1 pw
  shift
  pw=$(master_password "$t")
  run_psql "$t" postgres "$pw" "$@"
}

running() { [ -n "$(docker ps -q -f "name=^$1\$")" ]; }

kafka_up() {
  if ! running kafka; then
    docker rm -f kafka >/dev/null 2>&1 || true
    docker run -d --name kafka --network "$net" \
      -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
      -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092 \
      -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
      -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
      -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
      -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 "$kafka_image" >/dev/null
  fi
  for _ in $(seq 60); do
    docker exec kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:9092 >/dev/null 2>&1 && return
    sleep 2
  done
  echo "Kafka did not start" >&2
  return 1
}

kafka_topics() { docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 "$@"; }

setup() {
  local target=$1
  if running worker-a || running worker-b || running writer; then
    echo "stop the workers and the writer first" >&2
    exit 1
  fi
  mkdir -p "$work"
  [ -s "$work/publisher.pw" ] || (umask 077 && openssl rand -hex 24 >"$work/publisher.pw")
  PUBLISHER_PASSWORD=$(cat "$work/publisher.pw") as_master "$target" -f /harness/setup.sql
  # Recreated by the publisher role: proves rds_replication may manage a failover slot.
  run_psql "$target" outbox_publisher "$(cat "$work/publisher.pw")" \
    -c "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '$slot'" \
    -c "SELECT pg_create_logical_replication_slot('$slot', 'pgoutput', false, false, true)" >/dev/null

  kafka_up
  kafka_topics --delete --if-exists --topic "$topic" >/dev/null
  for _ in $(seq 30); do # deletion is asynchronous
    kafka_topics --create --if-not-exists --topic "$topic" --partitions 1 >/dev/null 2>&1 && break
    sleep 2
  done
  kafka_topics --describe --topic "$topic" >/dev/null
  echo "setup done: ledger empty, slot $slot created, topic $topic empty"
}

workers() {
  local action=$1 target=${2:-instance}
  case $action in
    start)
      kafka_up
      local h pw; h=$(host "$target"); pw=$(cat "$work/publisher.pw")
      for w in worker-a worker-b; do
        docker rm -f "$w" >/dev/null 2>&1 || true
        DB_PASSWORD=$pw docker run -d --name "$w" --network "$net" -v "$certs:/certs:ro" \
          -e DB_URL="jdbc:postgresql://$h:5432/validation?sslmode=$sslmode&sslrootcert=/certs/global-bundle.pem" \
          -e DB_USER=outbox_publisher -e DB_PASSWORD \
          -e OUTBOX_PREFIX=validation -e OUTBOX_PUBLICATION=validation_outbox -e OUTBOX_SLOT="$slot" \
          -e OUTBOX_ALLOWED_TOPICS="$topic" -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 publisher-worker >/dev/null
      done
      echo "workers started against $target" ;;
    stop) docker stop -t 30 worker-a worker-b ;;
    kill) docker kill worker-a worker-b ;;
    *) echo "usage: harness workers start|stop|kill [target]" >&2; exit 1 ;;
  esac
}

writer() {
  local action=$1 target=${2:-instance}
  case $action in
    start)
      local h pw; h=$(host "$target"); pw=$(master_password "$target")
      docker rm -f writer >/dev/null 2>&1 || true
      # Reconnects after errors (failover); an interrupted transaction rolls back and is not in the ledger.
      PGPASSWORD=$pw docker run -d --name writer --network "$net" -e PGPASSWORD \
        -v "$certs:/certs:ro" "$pg_image" bash -c \
        'while :; do psql "$0" -X -q -c "CALL write_events(1000, 0.02)" || sleep 1; done' \
        "$(conninfo "$h" postgres)" >/dev/null
      echo "writer started against $target" ;;
    stop)
      docker rm -f writer >/dev/null
      # The server would keep running the CALL (and committing) after its client is gone: end it, and wait.
      as_master "$target" -At -c "SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity
        WHERE query LIKE 'CALL write_events%' AND pid <> pg_backend_pid()" >/dev/null
      echo "writer stopped" ;;
    *) echo "usage: harness writer start|stop [target]" >&2; exit 1 ;;
  esac
}

slots() {
  as_master "$1" -c "SELECT pg_is_in_recovery() AS standby" -c "
    SELECT slot_name, slot_type, active, temporary, failover, synced, invalidation_reason, confirmed_flush_lsn,
           pg_size_pretty(pg_wal_lsn_diff(
             CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END,
             coalesce(confirmed_flush_lsn, restart_lsn))) AS behind
    FROM pg_replication_slots ORDER BY slot_name"
}

standby_slot() {
  local slots
  slots=$(as_master instance -At -c "SELECT slot_name FROM pg_replication_slots WHERE slot_type = 'physical'")
  if [ "$(echo "$slots" | grep -c .)" != 1 ]; then
    echo "expected one physical slot (the read replica's) on the instance, found: $slots" >&2
    exit 1
  fi
  echo "$slots"
}

check() {
  local target=$1
  if running writer; then
    echo "stop the writer first: harness writer stop" >&2
    exit 1
  fi
  local lsn ok
  lsn=$(as_master "$target" -At -c "SELECT pg_current_wal_lsn()")
  echo "waiting for slot $slot to confirm $lsn (everything committed so far is in Kafka)"
  for i in $(seq 60); do
    ok=$(as_master "$target" -At -c "SELECT confirmed_flush_lsn >= '$lsn' FROM pg_replication_slots WHERE slot_name = '$slot'")
    [ "$ok" = t ] && break
    if [ "$i" = 60 ]; then
      echo "slot did not confirm $lsn within 5 minutes: are the workers running? (harness logs)" >&2
      exit 1
    fi
    sleep 5
  done
  if ! docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$topic" \
    --from-beginning --timeout-ms 20000 --formatter-property print.timestamp=true 2>"$work/consumer.err" |
    awk -F'\t' '$1 ~ /^CreateTime:/ { sub(/^CreateTime:/, "", $1); print $2 "," $1 }' >"$work/consumed.csv"; then
    cat "$work/consumer.err" >&2
    exit 1
  fi
  as_master "$target" -f /harness/check.sql | tee "$work/check.out"
  grep -q '^PASS' "$work/check.out"
}

logs() {
  for c in worker-a worker-b; do
    echo "== $c"
    docker logs -t "$c" 2>&1 | grep -E 'ACTIVE|STANDBY|ERROR|WARN|Exception|started' | tail -n 40 || true
  done
  echo "== writer"
  docker logs -t writer 2>&1 | tail -n 20 || true
}

cmd=${1:-}
[ $# -gt 0 ] && shift
case $cmd in
  setup) setup "${1:-instance}" ;;
  workers) workers "${1:-}" "${2:-instance}" ;;
  writer) writer "${1:-}" "${2:-instance}" ;;
  slots) slots "${1:-instance}" ;;
  standby-slot) standby_slot ;;
  check) check "${1:-instance}" ;;
  logs) logs ;;
  *) sed -n '2,15p' "$0"; exit 1 ;;
esac
