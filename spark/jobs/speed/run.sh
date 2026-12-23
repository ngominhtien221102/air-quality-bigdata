#!/usr/bin/env bash
# Development run of the Speed Layer in this terminal. It stops with the Spark master container and is not restarted.
# For normal use start the service instead, which restarts by itself:  docker compose up -d speed-layer
#
#   spark/jobs/speed/run.sh                 # ES + Kafka sinks, Batch baseline from HDFS /data/parquet/baseline/
#   SPEED_PG=1 spark/jobs/speed/run.sh      # also upsert PostgreSQL `alerts` (PG_* from .env)
#   BASELINE_SOURCE=jdbc spark/jobs/speed/run.sh   # read station_baseline from PostgreSQL
#   spark/jobs/speed/run.sh --starting-offsets earliest   # extra args go to speed_layer.py
#
# Needs: docker compose up -d namenode datanode kafka kafka-init spark-ivy-init spark-master spark-worker elasticsearch es-init
set -euo pipefail
cd "$(dirname "$0")/../../.."
export MSYS_NO_PATHCONV=1   # Git Bash on Windows would rewrite the /opt/... paths

# Two copies would write to the same checkpoints and corrupt them.
if [ -n "$(docker ps -q --filter name='^aq-speed-layer$')" ]; then
  echo "The speed-layer service is already running. Stop it first: docker compose stop speed-layer" >&2
  exit 1
fi
if docker exec aq-spark-master pgrep -f speed/speed_layer.py >/dev/null; then
  echo "Another run is still active in aq-spark-master (Ctrl+C does not stop it). Stop it with:" >&2
  echo "  docker exec aq-spark-master pkill -INT -f speed/speed_layer.py" >&2
  exit 1
fi

envs=()
for v in SPEED_PG SPEED_PG_JDBC_URL SPEED_PG_USER SPEED_PG_PASSWORD BASELINE_SOURCE BASELINE_PATH \
         BASELINE_REFRESH_SEC SPEED_TRIGGER SPEED_STARTING_OFFSETS SPEED_SIM_ID_SUFFIX SPEED_COUNTRIES; do
  if [ -n "${!v:-}" ]; then envs+=(-e "$v=${!v}"); fi
done

exec docker exec "${envs[@]}" aq-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --total-executor-cores 2 --executor-memory 1g --driver-memory 1g \
  --conf spark.ui.showConsoleProgress=false \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 \
  /opt/spark-jobs/speed/speed_layer.py "$@"
