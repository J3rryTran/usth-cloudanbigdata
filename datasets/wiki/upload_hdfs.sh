#!/usr/bin/env bash
# Upload prepared Wikipedia datasets into HDFS. Run on a worker VM from the repository root:
#   bash datasets/wiki/upload_hdfs.sh ~/wiki-datasets            # all wiki-*.txt files
#   bash datasets/wiki/upload_hdfs.sh ~/wiki-datasets wiki-1g    # one dataset
# Layout: /data/wiki/plain/<name>/part-00000.txt  (uncompressed baseline, replication from hdfs/.env)
# Running on a worker makes the writer's local DataNode hold the first replica of every block.
set -euo pipefail
cd "$(dirname "$0")/../.."

SRC=$(cd "${1:?usage: $0 <dataset-dir> [name...]}" && pwd)
shift
. hdfs/.env
: "${MASTER_TS_IP:?}"
HDFS_ROOT=${HDFS_ROOT:-/data/wiki/plain}

if (($#)); then names=("$@"); else names=($(cd "$SRC" && ls wiki-*.txt | sed 's/\.txt$//')); fi

hdfs() {
  docker run --rm --network host \
    -e HADOOP_USER_NAME=root \
    -e "CORE-SITE.XML_fs.defaultFS=hdfs://$MASTER_TS_IP:9000" \
    -e "HDFS-SITE.XML_dfs.replication=${HDFS_REPLICATION:-2}" \
    -e "HDFS-SITE.XML_dfs.client.use.datanode.hostname=true" \
    -e JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=2 \
    -v "$SRC:/datasets:ro" \
    usth-hdfs-local:hadoop-3.5.0 hdfs "$@"
}

for name in "${names[@]}"; do
  start=$(date +%s.%N)
  hdfs dfs -mkdir -p "$HDFS_ROOT/$name"
  hdfs dfs -put -f "/datasets/$name.txt" "$HDFS_ROOT/$name/part-00000.txt"
  end=$(date +%s.%N)
  size=$(stat -c %s "$SRC/$name.txt")
  printf '%s uploaded: %d bytes in %.1f s (%.1f MB/s)  window=%s..%s\n' \
    "$name" "$size" "$(echo "$end - $start" | bc)" "$(echo "$size / ($end - $start) / 1000000" | bc -l)" "$start" "$end"
done
hdfs dfs -du -s -h "$HDFS_ROOT"/*
