#!/bin/bash
mkdir -p logs
while true; do
  echo "=== $(date '+%Y-%m-%d %H:%M:%S')"
  docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups 2>/dev/null
  sleep "${1:-30}"
done | tee -a logs/lag.log
