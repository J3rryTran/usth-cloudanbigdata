"""Benchmark applications for the compression study (Spark DataFrame API, JVM-only execution).

    spark-submit jobs/benchmark.py <app> --input <hdfs dir> --output <hdfs dir> [--codec C] [--rounds K]

Apps
  prepare      Rewrite a plain-text dataset with storage codec C (one output file per input split).
               Used to create the storage-compressed variants; its runtime is the cost of compressing.
  shufflecopy  I/O-bound. Read every line, hash-repartition all of it by page_id (full shuffle of the
               input volume), write it back. Almost no computation per byte.
  fingerprint  CPU-bound. Iterated SHA-256 (K rounds) of every paragraph, then a 256-bucket histogram.
               Reads the whole input but shuffles and writes almost nothing.
  textstats    Balanced. Regex-tokenise every paragraph to compute per-article word and paragraph
               counts, then shuffle-merge-join those statistics back onto every paragraph and write
               the enriched paragraphs. Tokenisation CPU plus a full shuffle and a full write.
  wordcount    Word count (regex tokenisation, group by word). Kept for reference: map-side partial
               aggregation shrinks its shuffle to a few percent of the input, so it is CPU-dominated.

Storage compression is the codec of the input variant that is read plus the codec used for the output
(--codec). Communication compression is set with spark.shuffle.compress / spark.io.compression.codec
at submit time; the jobs themselves do not touch it.

Input lines: page_id <TAB> title <TAB> paragraph.
"""

import argparse
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HADOOP_CODECS = {
    "none": "none",
    "snappy": "snappy",
    "lz4": "lz4",
    "gzip": "gzip",
    # Spark's text source has no short name for zstd; use Hadoop's codec class (needs libhadoop).
    "zstd": "org.apache.hadoop.io.compress.ZStandardCodec",
}


def read_lines(spark, path):
    return spark.read.text(path)


def split_fields(df):
    parts = F.split(F.col("value"), "\t", 3)
    return df.select(
        parts.getItem(0).cast("long").alias("page_id"),
        parts.getItem(1).alias("title"),
        parts.getItem(2).alias("text"),
        F.col("value"),
    )


def write_text(df, path, codec):
    df.write.mode("overwrite").option("compression", HADOOP_CODECS[codec]).text(path)


def app_prepare(spark, a):
    write_text(read_lines(spark, a.input), a.output, a.codec)


def app_shufflecopy(spark, a):
    df = split_fields(read_lines(spark, a.input))
    out = df.repartition(a.partitions, "page_id").select("value")
    write_text(out, a.output, a.codec)


def app_fingerprint(spark, a):
    df = split_fields(read_lines(spark, a.input))
    h = F.col("text")
    for _ in range(a.rounds):
        h = F.sha2(h, 256)
    hist = (
        df.select(F.substring(h, 1, 2).alias("bucket"))
        .groupBy("bucket").count()
        .select(F.concat_ws("\t", "bucket", F.col("count").cast("string")).alias("value"))
    )
    write_text(hist.coalesce(1), a.output, a.codec)


def app_wordcount(spark, a):
    df = split_fields(read_lines(spark, a.input))
    words = df.select(F.explode(F.split(F.lower(F.col("text")), r"[^\p{L}\p{N}']+")).alias("word"))
    counts = words.where(F.length("word") > 0).groupBy("word").count()
    out = counts.select(F.concat_ws("\t", "word", F.col("count").cast("string")).alias("value"))
    write_text(out, a.output, a.codec)


def app_textstats(spark, a):
    df = split_fields(read_lines(spark, a.input))
    tokens = F.size(F.split(F.lower(F.col("text")), r"[^\p{L}\p{N}']+"))
    stats = df.groupBy("page_id").agg(
        F.sum(tokens).alias("article_words"), F.count(F.lit(1)).alias("article_paragraphs")
    )
    # Force a shuffle on both sides; a broadcast join would hide the data movement under study.
    joined = df.join(stats.hint("shuffle_merge"), "page_id")
    # Tokenise once (in the aggregation); the output carries the article statistics only.
    out = joined.select(F.concat_ws(
        "\t", F.col("page_id").cast("string"), "article_words", "article_paragraphs",
        "title", "text").alias("value"))
    write_text(out, a.output, a.codec)


APPS = {
    "prepare": app_prepare,
    "shufflecopy": app_shufflecopy,
    "fingerprint": app_fingerprint,
    "textstats": app_textstats,
    "wordcount": app_wordcount,
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("app", choices=APPS)
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--codec", default="none", choices=HADOOP_CODECS)
    ap.add_argument("--rounds", type=int, default=8, help="SHA-256 rounds for fingerprint")
    ap.add_argument("--partitions", type=int, default=16, help="shuffle partitions for shufflecopy")
    ap.add_argument("--tag", default="", help="run identifier added to the application name")
    a = ap.parse_args()

    name = f"bench-{a.app}" + (f"-{a.tag}" if a.tag else "")
    spark = SparkSession.builder.appName(name).getOrCreate()
    t0 = time.time()
    APPS[a.app](spark, a)
    print(f"BENCH_RESULT app={a.app} app_id={spark.sparkContext.applicationId} "
          f"job_seconds={time.time() - t0:.3f}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
