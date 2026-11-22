#!/usr/bin/env bash
# Run codec_bench.py on this worker, pinned to one CPU, in a throw-away Python container.
#   bash experiments/codec_bench.sh /path/to/sample.txt > codec_bench.json
set -euo pipefail
cd "$(dirname "$0")"
SAMPLE=$(readlink -f "${1:?sample file}")
docker run --rm --cpuset-cpus=1 -m 2g \
  -e REPEATS="${REPEATS:-5}" \
  -v "$PWD/codec_bench.py:/bench.py:ro" -v "$SAMPLE:/sample:ro" \
  python:3.12-slim bash -c '
    pip install --quiet --disable-pip-version-check --root-user-action=ignore \
      lz4==4.3.3 python-snappy==0.7.3 zstandard==0.23.0 >&2 &&
    python /bench.py /sample'
