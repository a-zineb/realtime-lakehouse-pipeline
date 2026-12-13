#!/usr/bin/env bash
# Partie 5 - stop / restart test, run from the project root on the HOST (Git Bash):
#   bash scripts/run_part5_restart_test.sh
# Producer runs the whole time; the pipeline runs (A), stops for 2 min, then restarts (B)
# from the same checkpoints. All outputs go to logs/.
set -u
export MSYS_NO_PATHCONV=1
J="docker exec -w /workspace/scripts ff-jupyter"
mkdir -p logs

echo "[$(date +%T)] run A starts"
$J spark-submit part5_pipeline.py --duration 150 > logs/part5_runA.log 2>&1 &
A=$!
sleep 20
echo "[$(date +%T)] producer starts (400 s, 20 ev/s, speed x12)"
docker exec -w /workspace ff-jupyter python scripts/producer.py --mode kafka --rate 20 --speed 12 \
    --duration 400 > logs/producer_part5.log 2>&1 &
P=$!
wait $A
echo "[$(date +%T)] run A stopped - producer keeps running for 2 minutes"
STOP=$(date +%s)
$J spark-submit part5_checks.py --stage before > logs/part5_checks_before.log 2>&1
docker exec ff-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders \
    > logs/part5_kafka_offsets_before_restart.txt 2>&1
sleep $(( 120 - ($(date +%s) - STOP) ))

echo "[$(date +%T)] run B starts (same checkpoints)"
$J spark-submit part5_pipeline.py --duration 150 > logs/part5_runB.log 2>&1 &
B=$!
sleep 60
{
  echo "### kafka-consumer-groups.sh --list"
  docker exec ff-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
  echo; echo "### kafka-consumer-groups.sh --describe --all-groups (during run B)"
  docker exec ff-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
  echo; echo "### kafka-get-offsets.sh (log-end offsets)"
  docker exec ff-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders
} > logs/part5_consumer_groups.txt 2>&1
wait $P
echo "[$(date +%T)] producer stopped"
wait $B
echo "[$(date +%T)] run B stopped"
$J spark-submit part5_checks.py --stage after > logs/part5_checks_after.log 2>&1
echo "[$(date +%T)] done"
