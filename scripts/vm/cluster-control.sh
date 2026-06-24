#!/usr/bin/env bash
set -euo pipefail

ACTION="${1:-status}"

BIGDATA_HOME="${BIGDATA_HOME:-/home/hadoop/bigdata}"
HOST_IP="${HOST_IP:-192.168.153.129}"
KAFKA_TOPIC="${KAFKA_TOPIC:-movie_ratings}"
MYSQL_SERVICE="${MYSQL_SERVICE:-mysql}"

HADOOP_HOME="${HADOOP_HOME:-$BIGDATA_HOME/hadoop}"
KAFKA_HOME="${KAFKA_HOME:-$BIGDATA_HOME/kafka}"
ZOOKEEPER_HOME="${ZOOKEEPER_HOME:-$BIGDATA_HOME/zookeeper}"

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*"
}

try_sudo_systemctl() {
  local subcommand="$1"
  local service_name="$2"

  if command -v systemctl >/dev/null 2>&1; then
    if sudo -n true >/dev/null 2>&1; then
      sudo systemctl "$subcommand" "$service_name"
      log "systemctl $subcommand $service_name done"
    else
      log "skip systemctl $subcommand $service_name: sudo password required"
    fi
  fi
}

kill_yarn_apps() {
  if ! command -v yarn >/dev/null 2>&1; then
    return 0
  fi

  mapfile -t app_ids < <(yarn application -list 2>/dev/null | awk '/^application_/ {print $1}')
  if [[ "${#app_ids[@]}" -eq 0 ]]; then
    log "no running YARN applications found"
    return 0
  fi

  for app_id in "${app_ids[@]}"; do
    log "killing YARN application $app_id"
    yarn application -kill "$app_id" >/dev/null 2>&1 || true
  done
}

ensure_topic() {
  if ! "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$HOST_IP:9092" --list 2>/dev/null | grep -qx "$KAFKA_TOPIC"; then
    log "creating Kafka topic $KAFKA_TOPIC"
    "$KAFKA_HOME/bin/kafka-topics.sh" \
      --bootstrap-server "$HOST_IP:9092" \
      --create \
      --topic "$KAFKA_TOPIC" \
      --partitions 1 \
      --replication-factor 1 >/dev/null
  else
    log "Kafka topic $KAFKA_TOPIC already exists"
  fi
}

ensure_hdfs_dirs() {
  if ! command -v hdfs >/dev/null 2>&1; then
    return 0
  fi

  hdfs dfs -mkdir -p /movie/ods/ratings_stream >/dev/null 2>&1 || true
  hdfs dfs -mkdir -p /movie/dwd >/dev/null 2>&1 || true
  hdfs dfs -mkdir -p /movie/ads >/dev/null 2>&1 || true
  hdfs dfs -mkdir -p /spark-history >/dev/null 2>&1 || true
}

can_connect_kafka() {
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$HOST_IP:9092" --list >/dev/null 2>&1
}

clear_stale_kafka_broker_znode() {
  if ! jps | grep -q QuorumPeerMain; then
    return 0
  fi

  log "clearing stale ZooKeeper broker node /brokers/ids/1 if it exists"
  printf 'delete /brokers/ids/1\nquit\n' | "$ZOOKEEPER_HOME/bin/zkCli.sh" -server "$HOST_IP:2181" >/dev/null 2>&1 || true
}

start_kafka_with_retry() {
  if jps | grep -q Kafka; then
    log "Kafka already running"
    return 0
  fi

  log "starting Kafka"
  "$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_HOME/config/server.properties"
  sleep 8

  if can_connect_kafka; then
    log "Kafka startup ok"
    return 0
  fi

  log "Kafka not ready after first start, trying stale broker cleanup and retry"
  clear_stale_kafka_broker_znode
  "$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_HOME/config/server.properties"
  sleep 10

  if can_connect_kafka; then
    log "Kafka startup ok after retry"
    return 0
  fi

  log "Kafka startup failed after retry"
  return 1
}

start_cluster() {
  log "starting MySQL if possible"
  try_sudo_systemctl start "$MYSQL_SERVICE"

  if ! jps | grep -q NameNode; then
    log "starting HDFS"
    "$HADOOP_HOME/sbin/start-dfs.sh"
  else
    log "HDFS already running"
  fi

  if ! jps | grep -q ResourceManager; then
    log "starting YARN"
    "$HADOOP_HOME/sbin/start-yarn.sh"
  else
    log "YARN already running"
  fi

  if ! jps | grep -q QuorumPeerMain; then
    log "starting ZooKeeper"
    "$ZOOKEEPER_HOME/bin/zkServer.sh" start
  else
    log "ZooKeeper already running"
  fi

  start_kafka_with_retry

  sleep 6
  ensure_topic
  ensure_hdfs_dirs
  status_cluster
}

stop_cluster() {
  log "stopping running YARN applications first"
  kill_yarn_apps

  if jps | grep -q Kafka; then
    log "stopping Kafka"
    "$KAFKA_HOME/bin/kafka-server-stop.sh" >/dev/null 2>&1 || true
    sleep 3
  else
    log "Kafka already stopped"
  fi

  if jps | grep -q QuorumPeerMain; then
    log "stopping ZooKeeper"
    "$ZOOKEEPER_HOME/bin/zkServer.sh" stop >/dev/null 2>&1 || true
  else
    log "ZooKeeper already stopped"
  fi

  if jps | grep -q ResourceManager || jps | grep -q NodeManager; then
    log "stopping YARN"
    "$HADOOP_HOME/sbin/stop-yarn.sh" >/dev/null 2>&1 || true
  else
    log "YARN already stopped"
  fi

  if jps | grep -q NameNode || jps | grep -q DataNode; then
    log "stopping HDFS"
    "$HADOOP_HOME/sbin/stop-dfs.sh" >/dev/null 2>&1 || true
  else
    log "HDFS already stopped"
  fi

  log "stopping MySQL if possible"
  try_sudo_systemctl stop "$MYSQL_SERVICE"

  status_cluster
}

status_cluster() {
  log "jps status"
  jps || true

  log "port status"
  ss -ltnp 2>/dev/null | egrep '(:3306|:2181|:9092|:8032|:9000|:9870|:8088)' || true

  if command -v mysqladmin >/dev/null 2>&1; then
    mysqladmin --host=127.0.0.1 --port=3306 ping >/dev/null 2>&1 \
      && log "MySQL ping ok" \
      || log "MySQL ping failed or auth required"
  fi

  if jps | grep -q Kafka; then
    log "Kafka topics"
    "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$HOST_IP:9092" --list 2>/dev/null || true
  fi
}

main() {
  source ~/.bashrc >/dev/null 2>&1 || true

  case "$ACTION" in
    start)
      start_cluster
      ;;
    stop)
      stop_cluster
      ;;
    restart)
      stop_cluster
      start_cluster
      ;;
    status)
      status_cluster
      ;;
    *)
      echo "Usage: $0 {start|stop|restart|status}" >&2
      exit 1
      ;;
  esac
}

main "$@"
