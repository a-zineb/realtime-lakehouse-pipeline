#!/usr/bin/env bash
# Partie 6 - runs the GraphX Scala script with spark-shell inside the jupyter container.
# Run from the project root on the HOST (Git Bash): bash scripts/run_part6_graphx.sh
export MSYS_NO_PATHCONV=1
mkdir -p logs
docker exec -w /workspace ff-jupyter spark-shell \
  --master spark://spark-master:7077 \
  --name FastFood-Part6-GraphX \
  --conf spark.driver.host=jupyter --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.executor.memory=768m --conf spark.cores.max=4 \
  --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin123 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  -i /workspace/scripts/part6_graphx.scala < /dev/null 2>&1 | tee logs/part6_graphx.log
