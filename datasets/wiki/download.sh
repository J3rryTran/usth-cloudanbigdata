#!/usr/bin/env bash
# Re-create the four benchmark datasets (wiki-256m, wiki-512m, wiki-1g, wiki-2g) from scratch:
# download the English Wikipedia dump parts of 1 November 2026, verify them, extract the
# article text, cut the nested subsets, and verify that the result is byte-identical to the
# datasets used in the experiments.
#
#   bash datasets/wiki/download.sh [WORKDIR]        # default WORKDIR: ~/usth-data/wiki
#
# Needs: curl, sha1sum, sha256sum, python3 (standard library only). About 1.6 GB download,
# 7 GB of disk in total, and 3-10 minutes of CPU for the extraction (4 processes).
#
# Wikimedia keeps a dump on dumps.wikimedia.org for a few months only. If the files are gone,
# point WIKI_MIRROR at a mirror or archive that keeps the 20261101 dump (list of mirrors:
# https://dumps.wikimedia.org/mirrors.html); the SHA-1 check guarantees the same input.
#   WIKI_MIRROR=https://<mirror>/enwiki/20261101 bash datasets/wiki/download.sh
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
WORK=${1:-$HOME/usth-data/wiki}
MIRROR=${WIKI_MIRROR:-https://dumps.wikimedia.org/enwiki/20261101}

mkdir -p "$WORK/dump" "$WORK/text" "$WORK/datasets"

echo "== 1/4 download dump parts to $WORK/dump"
while read -r sum file; do
  if [ -f "$WORK/dump/$file" ] && echo "$sum  $WORK/dump/$file" | sha1sum -c --status; then
    echo "   $file: already present"
    continue
  fi
  curl -fL --retry 5 --retry-delay 10 -C - -A "usth-compression-benchmark/1.0" \
       -o "$WORK/dump/$file" "$MIRROR/$file"
done < "$HERE/SHA1SUMS"
(cd "$WORK/dump" && sha1sum -c "$HERE/SHA1SUMS")

echo "== 2/4 extract article paragraphs to $WORK/text"
python3 "$HERE/prepare_wiki.py" extract "$WORK"/dump/enwiki-20261101-pages-articles*.bz2 -o "$WORK/text"

echo "== 3/4 cut nested subsets to $WORK/datasets"
python3 "$HERE/prepare_wiki.py" subsets "$WORK/text" -o "$WORK/datasets" \
  --sizes 256M 512M 1G 2G --order-from "$HERE/manifest.json"

echo "== 4/4 verify against the datasets used in the experiments"
(cd "$WORK/datasets" && sha256sum -c "$HERE/SHA256SUMS")
echo "Done. Upload to HDFS from a worker with: bash datasets/wiki/upload_hdfs.sh $WORK/datasets"
