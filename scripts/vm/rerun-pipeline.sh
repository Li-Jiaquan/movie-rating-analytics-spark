#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="${PROJECT_DIR:-/home/hadoop/course-design}"
BIGDATA_HOME="${BIGDATA_HOME:-/home/hadoop/bigdata}"
HOST_IP="${HOST_IP:-192.168.153.129}"
KAFKA_TOPIC="${KAFKA_TOPIC:-movie_ratings}"
JAR_PATH="${JAR_PATH:-$PROJECT_DIR/sparkmoviedesign_2.12-0.1.0.jar}"
CLUSTER_SCRIPT="${CLUSTER_SCRIPT:-$PROJECT_DIR/scripts/vm/cluster-control.sh}"
LOG_DIR="${LOG_DIR:-$PROJECT_DIR/logs}"
COLLECTOR_LOG="$LOG_DIR/kafka-collector-rerun.log"

MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_DATABASE="${MYSQL_DATABASE:-spark_movie}"
MYSQL_USER="${MYSQL_USER:-spark}"
MYSQL_PASSWORD="${MYSQL_PASSWORD:-1234}"
MYSQL_RATINGS_TABLE="${MYSQL_RATINGS_TABLE:-rating_events}"

WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-900}"
WAIT_INTERVAL_SECONDS="${WAIT_INTERVAL_SECONDS:-5}"

HADOOP_HOME="${HADOOP_HOME:-$BIGDATA_HOME/hadoop}"
KAFKA_HOME="${KAFKA_HOME:-$BIGDATA_HOME/kafka}"
SPARK_HOME="${SPARK_HOME:-$BIGDATA_HOME/spark}"

COLLECTOR_APP_NAME="${COLLECTOR_APP_NAME:-KafkaMovieCollector}"
MAIN_APP_NAME="${MAIN_APP_NAME:-SparkMovieCourseDesign}"

log() {
  printf '[%s] %s\n' "$(date '+%F %T')" "$*"
}

kill_matching_yarn_apps() {
  local pattern="$1"
  if ! command -v yarn >/dev/null 2>&1; then
    return 0
  fi

  mapfile -t app_ids < <(yarn application -list 2>/dev/null | awk -v p="$pattern" '$0 ~ p && $1 ~ /^application_/ {print $1}')
  if [[ "${#app_ids[@]}" -eq 0 ]]; then
    return 0
  fi

  for app_id in "${app_ids[@]}"; do
    log "killing YARN application $app_id for pattern $pattern"
    yarn application -kill "$app_id" >/dev/null 2>&1 || true
  done

  sleep 5
}

reset_kafka_topic() {
  log "resetting Kafka topic $KAFKA_TOPIC"
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$HOST_IP:9092" --delete --topic "$KAFKA_TOPIC" >/dev/null 2>&1 || true
  sleep 3
  "$KAFKA_HOME/bin/kafka-topics.sh" \
    --bootstrap-server "$HOST_IP:9092" \
    --create \
    --topic "$KAFKA_TOPIC" \
    --partitions 1 \
    --replication-factor 1 >/dev/null 2>&1 || true
}

reset_hdfs_paths() {
  log "resetting HDFS ODS / DWD / ADS paths"
  hdfs dfs -rm -r -f /movie/ods/ratings_stream >/dev/null 2>&1 || true
  hdfs dfs -rm -r -f /movie/ods/movies >/dev/null 2>&1 || true
  hdfs dfs -rm -r -f /movie/checkpoint/movie_ratings >/dev/null 2>&1 || true
  hdfs dfs -rm -r -f /movie/dwd >/dev/null 2>&1 || true
  hdfs dfs -rm -r -f /movie/ads >/dev/null 2>&1 || true

  hdfs dfs -mkdir -p /movie/ods/ratings_stream >/dev/null 2>&1
  hdfs dfs -mkdir -p /movie/dwd >/dev/null 2>&1
  hdfs dfs -mkdir -p /movie/ads >/dev/null 2>&1
}

get_mysql_rating_count() {
  MYSQL_PWD="$MYSQL_PASSWORD" mysql \
    --host="$MYSQL_HOST" \
    --port="$MYSQL_PORT" \
    --user="$MYSQL_USER" \
    --database="$MYSQL_DATABASE" \
    --batch --skip-column-names \
    -e "SELECT COUNT(*) FROM $MYSQL_RATINGS_TABLE;"
}

get_ods_total_lines() {
  hdfs dfs -cat /movie/ods/ratings_stream/part-* 2>/dev/null | wc -l | tr -d ' '
}

get_ods_part_count() {
  hdfs dfs -ls /movie/ods/ratings_stream 2>/dev/null | awk '/part-/ {count++} END {print count+0}'
}

get_ods_data_lines() {
  local total_lines
  local part_count
  total_lines="$(get_ods_total_lines)"
  part_count="$(get_ods_part_count)"
  if [[ "$total_lines" -lt "$part_count" ]]; then
    echo 0
  else
    echo $((total_lines - part_count))
  fi
}

start_collector() {
  mkdir -p "$LOG_DIR"
  : > "$COLLECTOR_LOG"

  log "starting KafkaCollectorApp in background"
  nohup "$SPARK_HOME/bin/spark-submit" \
    --class KafkaCollectorApp \
    --master yarn \
    --deploy-mode client \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 \
    "$JAR_PATH" > "$COLLECTOR_LOG" 2>&1 &

  sleep 20
  tail -n 30 "$COLLECTOR_LOG" || true
}

run_producer() {
  log "running KafkaProducerApp from MySQL"
  MYSQL_HOST="$MYSQL_HOST" \
  MYSQL_PORT="$MYSQL_PORT" \
  MYSQL_DATABASE="$MYSQL_DATABASE" \
  MYSQL_USER="$MYSQL_USER" \
  MYSQL_PASSWORD="$MYSQL_PASSWORD" \
  "$SPARK_HOME/bin/spark-submit" \
    --class KafkaProducerApp \
    --master yarn \
    --deploy-mode client \
    --packages com.mysql:mysql-connector-j:8.4.0,org.apache.kafka:kafka-clients:3.6.2 \
    "$JAR_PATH"
}

wait_for_ods_completion() {
  local expected_count="$1"
  local elapsed=0

  log "waiting for ODS ratings_stream to reach MySQL event count: $expected_count"
  while (( elapsed < WAIT_TIMEOUT_SECONDS )); do
    local current_count
    current_count="$(get_ods_data_lines)"
    log "ODS progress: $current_count / $expected_count"
    if [[ "$current_count" -ge "$expected_count" ]]; then
      log "ODS catch-up completed"
      return 0
    fi
    sleep "$WAIT_INTERVAL_SECONDS"
    elapsed=$((elapsed + WAIT_INTERVAL_SECONDS))
  done

  log "ODS wait timeout reached"
  return 1
}

stop_collector() {
  log "stopping collector YARN application if it is still running"
  kill_matching_yarn_apps "$COLLECTOR_APP_NAME"
}

run_main() {
  log "running MainApp"
  MYSQL_HOST="$MYSQL_HOST" \
  MYSQL_PORT="$MYSQL_PORT" \
  MYSQL_DATABASE="$MYSQL_DATABASE" \
  MYSQL_USER="$MYSQL_USER" \
  MYSQL_PASSWORD="$MYSQL_PASSWORD" \
  "$SPARK_HOME/bin/spark-submit" \
    --class MainApp \
    --master yarn \
    --deploy-mode client \
    --packages com.mysql:mysql-connector-j:8.4.0 \
    "$JAR_PATH"
}

print_summary() {
  log "pipeline summary"
  echo "mysql_rating_count=$(get_mysql_rating_count)"
  echo "ods_total_lines=$(get_ods_total_lines)"
  echo "ods_data_lines=$(get_ods_data_lines)"
  hdfs dfs -cat /movie/ads/rdd_movie_count/part-* | head -n 5 || true
  echo "---"
  hdfs dfs -cat /movie/ads/rdd_rating_count/part-* | head -n 5 || true
  echo "---"
  hdfs dfs -cat /movie/ads/sql_hot_movie_top10/part-* | head -n 10 || true
}

main() {
  source ~/.bashrc >/dev/null 2>&1 || true

  if [[ ! -x "$CLUSTER_SCRIPT" ]]; then
    chmod +x "$CLUSTER_SCRIPT"
  fi

  log "ensuring cluster services are up"
  bash "$CLUSTER_SCRIPT" start

  log "cleaning old Spark applications"
  kill_matching_yarn_apps "$COLLECTOR_APP_NAME"
  kill_matching_yarn_apps "$MAIN_APP_NAME"

  reset_kafka_topic
  reset_hdfs_paths
  start_collector
  run_producer

  local expected_count
  expected_count="$(get_mysql_rating_count)"
  wait_for_ods_completion "$expected_count"

  stop_collector
  run_main
  print_summary
}

main "$@"
