#!/usr/bin/env bash
# Submit one benchmark run from this worker (client mode; the driver runs here, outside usthcluster.slice).
#   bash experiments/submit.sh [--conf key=value ...] -- <jobs/benchmark.py arguments>
# Settings that every run shares are fixed below so that only the compression settings vary.
set -euo pipefail
cd "$(dirname "$0")/.."
. hdfs/.env

confs=()
while (($#)) && [[ $1 != -- ]]; do
  [[ $1 == --conf ]] || { echo "unexpected argument: $1" >&2; exit 2; }
  confs+=(--conf "$2"); shift 2
done
shift || true

exec docker run --rm --network host -m 768m \
  -e SPARK_LOCAL_IP="$NODE_TS_IP" -e SPARK_LOCAL_HOSTNAME="$NODE_TS_IP" -e HADOOP_USER_NAME=root \
  -v "$PWD/hdfs/conf/core-site.xml:/opt/hadoop-conf/core-site.xml:ro" \
  -v "$PWD/hdfs/conf/hdfs-site.xml:/opt/hadoop-conf/hdfs-site.xml:ro" \
  -v "$PWD/spark/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf:ro" \
  -v "$PWD/jobs:/opt/spark/jobs:ro" \
  usth-cloudandbigdata:spark-4.2.1 \
  spark-submit --master "spark://$MASTER_TS_IP:7077" \
    --conf spark.sql.adaptive.enabled=false \
    --conf spark.rdd.compress=false \
    --conf spark.ui.showConsoleProgress=false \
    "${confs[@]}" \
    /opt/spark/jobs/benchmark.py "$@"
