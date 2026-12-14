#!/bin/bash
set -e
K="docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092"
for topic in vacancies answers; do
  $K --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1 --config retention.ms=-1
done
$K --describe
