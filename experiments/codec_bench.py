#!/usr/bin/env python3
"""Intrinsic characteristics of the compression codecs (brief, section 4).

Measures compression ratio, compression and decompression time/throughput and CPU time of each codec
on the same Wikipedia text, single-threaded, on a worker VM's CPU (the CPU the cluster runs on).
Data is processed in 4 MiB chunks, like a stream compressor fed by Hadoop or Spark buffers.

Run on a worker (Python libraries are installed in a throw-away container):
    bash experiments/codec_bench.sh <sample file> > results/codec_bench.json
"""

import json
import os
import platform
import statistics
import sys
import time
import zlib

import lz4.frame
import snappy
import zstandard

CHUNK = 4 << 20
REPEATS = int(os.environ.get("REPEATS", "5"))


def gzip_c(level):
    def comp(b):
        c = zlib.compressobj(level, zlib.DEFLATED, 31)  # gzip container, like Hadoop's GzipCodec
        return c.compress(b) + c.flush()
    return comp, lambda b: zlib.decompress(b, 47)


def zstd_c(level):
    cctx, dctx = zstandard.ZstdCompressor(level=level), zstandard.ZstdDecompressor()
    return cctx.compress, dctx.decompress


CODECS = {
    "snappy": (snappy.compress, snappy.uncompress),
    "lz4": (lambda b: lz4.frame.compress(b, compression_level=0), lz4.frame.decompress),
    "gzip-1": gzip_c(1),
    "gzip-6": gzip_c(6),          # Hadoop GzipCodec default (zlib default level)
    "zstd-1": zstd_c(1),          # Spark default for spark.io.compression.zstd.level
    "zstd-3": zstd_c(3),          # Hadoop ZStandardCodec default (io.compression.codec.zstd.level)
    "zstd-9": zstd_c(9),
}


def measure(name, comp, decomp, chunks, total):
    rows = []
    for _ in range(REPEATS):
        w0, c0 = time.perf_counter(), time.process_time()
        packed = [comp(c) for c in chunks]
        w1, c1 = time.perf_counter(), time.process_time()
        out = [decomp(p) for p in packed]
        w2, c2 = time.perf_counter(), time.process_time()
        assert sum(map(len, out)) == total, name
        rows.append({
            "compressed_bytes": sum(map(len, packed)),
            "compress_wall_s": w1 - w0, "compress_cpu_s": c1 - c0,
            "decompress_wall_s": w2 - w1, "decompress_cpu_s": c2 - c1,
        })
        del packed, out

    def stat(key):
        vals = [r[key] for r in rows]
        return statistics.mean(vals), (statistics.stdev(vals) if len(vals) > 1 else 0.0)

    cb = rows[0]["compressed_bytes"]
    res = {"codec": name, "input_bytes": total, "compressed_bytes": cb, "ratio": total / cb,
           "space_saving_pct": 100 * (1 - cb / total), "repeats": REPEATS}
    for key in ("compress_wall_s", "compress_cpu_s", "decompress_wall_s", "decompress_cpu_s"):
        res[key], res[key + "_std"] = stat(key)
    res["compress_MBps"] = total / res["compress_wall_s"] / 1e6
    res["decompress_MBps"] = total / res["decompress_wall_s"] / 1e6
    # CPU seconds spent per GB of uncompressed data (the cost a job pays per GB processed).
    res["compress_cpu_s_per_GB"] = res["compress_cpu_s"] / (total / 1e9)
    res["decompress_cpu_s_per_GB"] = res["decompress_cpu_s"] / (total / 1e9)
    return res


def main():
    path = sys.argv[1]
    data = open(path, "rb").read()
    chunks = [data[i:i + CHUNK] for i in range(0, len(data), CHUNK)]
    results = []
    for name, (comp, decomp) in CODECS.items():
        r = measure(name, comp, decomp, chunks, len(data))
        print(f"{name:8s} ratio={r['ratio']:.2f} comp={r['compress_MBps']:.0f}MB/s "
              f"decomp={r['decompress_MBps']:.0f}MB/s", file=sys.stderr)
        results.append(r)
    print(json.dumps({
        "sample": os.path.basename(path), "sample_bytes": len(data), "chunk_bytes": CHUNK,
        "host": platform.node(), "cpu": platform.processor() or platform.machine(),
        "python": platform.python_version(),
        "versions": {"lz4": lz4.__version__, "zstandard": zstandard.__version__,
                     "zlib": zlib.ZLIB_RUNTIME_VERSION},
        "results": results,
    }, indent=2))


if __name__ == "__main__":
    main()
