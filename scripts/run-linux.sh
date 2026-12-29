#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
: "${JAVA_HOME:=$HOME/lab2-20261027/jdk8}"
: "${HADOOP_HOME:=$HOME/lab2-20261027/hadoop-3.3.6}"
: "${HADOOP_CONF_DIR:=$HOME/lab2-20261027/conf}"
: "${SPARK_HOME:=$HOME/lab3-run/spark-3.5.7-bin-hadoop3}"
export JAVA_HOME HADOOP_HOME HADOOP_CONF_DIR SPARK_HOME
export HADOOP_HEAPSIZE_MAX=128
export HADOOP_LOG_DIR="$HOME/lab2-20261027/logs" HADOOP_PID_DIR="$HOME/lab2-20261027/pids"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$SPARK_HOME/bin:$PATH"
export HADOOP_MAPRED_HOME="$HADOOP_HOME" HADOOP_COMMON_HOME="$HADOOP_HOME" HADOOP_HDFS_HOME="$HADOOP_HOME" HADOOP_YARN_HOME="$HADOOP_HOME"
export PYSPARK_PYTHON=python3 PYSPARK_DRIVER_PYTHON=python3
mkdir -p results
{ date -Is; uname -a; cat /etc/os-release; free -m; java -version; hadoop version; python3 --version; } >results/environment.txt 2>&1
for pair in 'namenode NameNode' 'datanode DataNode'; do
 read -r daemon cls <<< "$pair"
 if ! jps | awk '{print $2}' | grep -qx "$cls"; then hdfs --daemon start "$daemon"; fi
done
for pair in 'resourcemanager ResourceManager' 'nodemanager NodeManager'; do
 read -r daemon cls <<< "$pair"
 if ! jps | awk '{print $2}' | grep -qx "$cls"; then yarn --daemon start "$daemon"; fi
done
for i in $(seq 1 60); do if hdfs dfs -ls / >/dev/null 2>&1 && yarn node -list 2>/dev/null | grep -q RUNNING; then break; fi; sleep 2; done
jps >results/jps.txt
hdfs dfsadmin -safemode wait >results/safemode.txt 2>&1
hdfs dfsadmin -report >results/hdfs-report.txt
base="/user/$(whoami)/lab5-$(date +%Y%m%d%H%M%S)"
hdfs dfs -mkdir -p "$base"
hdfs dfs -put data/access.jsonl "$base/access.jsonl"
printf '%s\n' "$base" >results/hdfs-base.txt
hdfs dfs -cat "$base/access.jsonl" | sha256sum >results/hdfs-input-sha256.txt
spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 1 --executor-memory 512m --driver-memory 512m --conf spark.yarn.am.memory=512m --conf spark.ui.enabled=false --py-files src/common.py src/analyze.py "$base/access.jsonl" results/analysis.json >results/spark.log 2>&1
app=$(python3 -c 'import json;print(json.load(open("results/analysis.json"))["runtime"]["application_id"])')
yarn application -status "$app" >results/yarn-status.txt 2>&1
python3 scripts/verify.py >results/verification.log
echo LAB5_COMPLETE
