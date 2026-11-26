#!/usr/bin/env bash
set -e
cd /home/ubuntu/Bigdata-NASA-Eonet-Pipeline

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop
export YARN_CONF_DIR=/opt/hadoop/etc/hadoop
export PYSPARK_DRIVER_PYTHON=/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
export PYSPARK_PYTHON=python3

SPARK_VER=$(ls /opt/spark/jars/spark-core_2.13-*.jar | sed -E 's/.*spark-core_2\.13-([0-9]+\.[0-9]+\.[0-9]+)\.jar/\1/')

exec /opt/spark/bin/spark-submit \
  --name "NASA-EONET-Structured-Streaming" \
  --master yarn \
  --deploy-mode client \
  --driver-memory 768m \
  --executor-memory 1g \
  --conf spark.executor.memoryOverhead=384m \
  --executor-cores 2 \
  --num-executors 1 \
  --conf spark.yarn.am.memory=512m \
  --conf spark.sql.shuffle.partitions=4 \
  --conf spark.sql.parquet.compression.codec=gzip \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VER} \
  /home/ubuntu/Bigdata-NASA-Eonet-Pipeline/spark_streaming/eonet_stream.py
