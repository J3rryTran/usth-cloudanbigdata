#!/usr/bin/env python3
"""Run the full experiment matrix and record one JSON file per run.

Runs on the monitoring host (the laptop). Each run is submitted on worker-1 over SSH, and its
metrics are collected from Prometheus and the Spark event log (monitoring/runmetrics.py).

    python3 experiments/run_matrix.py                      # everything (resumable)
    python3 experiments/run_matrix.py --sizes wiki-256m --reps 1 --apps shufflecopy   # subset
    python3 experiments/run_matrix.py --dry-run            # print the plan

Matrix (per dataset size, per application, per repetition):
  C0          storage none      shuffle off
  C1-<codec>  storage <codec>   shuffle off      codec in snappy, lz4, gzip, zstd
  C2-<codec>  storage none      shuffle <codec>  codec in lz4, snappy, zstd   (Spark has no gzip shuffle codec)
  C3-<codec>  storage <codec>   shuffle <codec>  codec in snappy, lz4, zstd

Procedure per size (sizes are processed one at a time to stay within the 20 GB HDFS quota):
  1. "prepare" runs write the dataset once per storage codec (/data/wiki/<size>/<codec>), which also
     measures the cost of compressing it in the cluster.
  2. The plain upload of that size is deleted (the "none" variant holds the same lines).
  3. All (app, config) runs, repeated --reps times; the order is shuffled within each repetition.
  4. The size's variants are deleted.
Before every run the page cache of both workers is dropped, so that every run reads from disk.
"""

from __future__ import annotations

import argparse
import json
import random
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "monitoring"))
import runmetrics  # noqa: E402

WORKERS = ["192.168.122.101", "192.168.122.102"]
DRIVER = WORKERS[0]
REMOTE_REPO = "usth-cloudanbigdata"
WEBHDFS = runmetrics.WEBHDFS
SIZES = ["wiki-256m", "wiki-512m", "wiki-1g", "wiki-2g"]
APPS = ["shufflecopy", "fingerprint", "textstats"]
STORAGE_CODECS = ["none", "snappy", "lz4", "gzip", "zstd"]

CONFIGS = [("C0", "none", "off")]
CONFIGS += [(f"C1-{c}", c, "off") for c in ["snappy", "lz4", "gzip", "zstd"]]
CONFIGS += [(f"C2-{c}", "none", c) for c in ["lz4", "snappy", "zstd"]]
CONFIGS += [(f"C3-{c}", c, c) for c in ["snappy", "lz4", "zstd"]]

RAW = ROOT / "results" / "raw"
LOG = ROOT / "results" / "run_matrix.log"


def log(msg: str) -> None:
    line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    print(line, flush=True)
    with open(LOG, "a") as f:
        f.write(line + "\n")


def ssh(host: str, cmd: str, timeout: float = 7200) -> subprocess.CompletedProcess:
    return subprocess.run(["ssh", "-o", "BatchMode=yes", f"ubuntu@{host}", cmd],
                          capture_output=True, text=True, timeout=timeout)


# ---------------------------------------------------------------- HDFS (WebHDFS, from the laptop)
def hdfs(path: str, op: str, method: str = "GET", **params) -> dict:
    q = urllib.parse.urlencode({"op": op, "user.name": "root", **params})
    req = urllib.request.Request(f"{WEBHDFS}{urllib.parse.quote(path)}?{q}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            body = r.read()
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return {}
        raise


def hdfs_size(path: str) -> int | None:
    s = hdfs(path, "GETCONTENTSUMMARY").get("ContentSummary")
    return s["length"] if s else None


def hdfs_files(path: str) -> int | None:
    s = hdfs(path, "GETCONTENTSUMMARY").get("ContentSummary")
    return s["fileCount"] if s else None


def hdfs_headroom() -> int | None:
    """Bytes left under the root space quota (replicas included), or None without a quota."""
    s = hdfs("/", "GETCONTENTSUMMARY").get("ContentSummary") or {}
    q = s.get("spaceQuota", -1)
    return q - s.get("spaceConsumed", 0) if q and q > 0 else None


def hdfs_rm(path: str) -> None:
    hdfs(path, "DELETE", method="DELETE", recursive="true")


def variant(size: str, codec: str) -> str:
    return f"/data/wiki/{size}/{codec}"


# ---------------------------------------------------------------- runs
def drop_caches() -> None:
    for w in WORKERS:
        ssh(w, "sync; echo 3 | sudo tee /proc/sys/vm/drop_caches >/dev/null", timeout=120)


def shuffle_confs(shuffle: str) -> list[str]:
    if shuffle == "off":
        return ["spark.shuffle.compress=false", "spark.shuffle.spill.compress=false"]
    return ["spark.shuffle.compress=true", "spark.shuffle.spill.compress=true",
            f"spark.io.compression.codec={shuffle}"]


def submit(app: str, inp: str, out: str, codec: str, shuffle: str, tag: str) -> tuple[str | None, str, float, float]:
    confs = " ".join(f"--conf {c}" for c in shuffle_confs(shuffle))
    cmd = (f"cd {REMOTE_REPO} && bash experiments/submit.sh {confs} -- {app} "
           f"--input hdfs://{inp} --output hdfs://{out} --codec {codec} --tag {tag}")
    t0 = time.time()
    p = ssh(DRIVER, cmd)
    t1 = time.time()
    m = re.search(r"BENCH_RESULT .*app_id=(\S+)", p.stdout + p.stderr)
    tail = "\n".join((p.stdout + p.stderr).strip().splitlines()[-15:])
    return (m.group(1) if m else None), tail, t0, t1


def record(run: dict, app_id: str) -> dict:
    for attempt in range(5):
        try:
            run["metrics"] = runmetrics.spark_metrics(app_id)
            break
        except SystemExit:
            time.sleep(3)  # event log may still be closing
    else:
        run["metrics"] = None
    s = run["metrics"]
    start, end = (s["start"], s["end"]) if s else (run["submit_start"], run["submit_end"])
    time.sleep(2)  # let Prometheus scrape the end of the run
    run["node"] = runmetrics.node_metrics(start - 1, end + 1)
    return run


def execute(run_id: str, app: str, inp: str, out: str, codec: str, shuffle: str, extra: dict) -> bool:
    path = RAW / f"{run_id}.json"
    if path.exists():
        return True
    headroom = hdfs_headroom()
    if headroom is not None and headroom < 3 * 2**30:
        # Writes that hit the quota fail and are retried by Spark, which inflates the run time.
        log(f"WARN {run_id}: only {headroom / 2**30:.1f} GiB left under the HDFS quota")
    for attempt in (1, 2):
        drop_caches()
        time.sleep(2)
        app_id, tail, t0, t1 = submit(app, inp, out, codec, shuffle, run_id)
        if app_id:
            break
        log(f"FAIL {run_id} attempt {attempt}:\n{tail}")
        hdfs_rm(out)
        time.sleep(10)
    else:
        return False
    run = {"run_id": run_id, "app": app, "storage": codec, "shuffle": shuffle, "input": inp,
           "output": out, "app_id": app_id, "submit_start": t0, "submit_end": t1,
           "input_bytes_hdfs": hdfs_size(inp), "input_files": hdfs_files(inp),
           "output_bytes_hdfs": hdfs_size(out), "output_files": hdfs_files(out),
           "hdfs_headroom_before": headroom, **extra}
    record(run, app_id)
    if not extra.get("keep_output"):
        hdfs_rm(out)
    path.write_text(json.dumps(run, indent=1, default=str))
    dur = run["metrics"]["duration_s"] if run["metrics"] else t1 - t0
    log(f"OK   {run_id} {app_id} {dur:.1f}s")
    return True


def prepare_size(size: str) -> None:
    plain = f"/data/wiki/plain/{size}"
    for codec in STORAGE_CODECS:
        target = variant(size, codec)
        run_id = f"prepare_{size}_{codec}"
        measured = (RAW / f"{run_id}.json").exists()
        if measured and hdfs_size(target):
            continue
        if hdfs_size(plain) is None:
            raise SystemExit(f"{plain} is missing; upload it with datasets/wiki/upload_hdfs.sh")
        hdfs_rm(target)
        kind = "prepare"
        if measured:
            # The variant was deleted after its measured write (a later re-run needs it again).
            # Rebuild it under another id so the campaign's prepare measurement is kept.
            run_id, kind = f"rebuild_{run_id}_{time.strftime('%Y%m%dT%H%M%S')}", "rebuild"
        ok = execute(run_id, "prepare", plain, target, codec, "off",
                     {"kind": kind, "size": size, "config": f"prepare-{codec}", "rep": 1,
                      "keep_output": True})
        if not ok or not hdfs_size(target):
            raise SystemExit(f"prepare failed for {size}/{codec}")
    # The "none" variant contains the same lines in the same layout as the compressed variants.
    hdfs_rm(plain)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sizes", nargs="+", default=SIZES)
    ap.add_argument("--apps", nargs="+", default=APPS)
    ap.add_argument("--configs", nargs="+", default=[c[0] for c in CONFIGS])
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--keep-variants", action="store_true", help="do not delete a size's variants at the end")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()

    RAW.mkdir(parents=True, exist_ok=True)
    configs = [c for c in CONFIGS if c[0] in a.configs]
    total = len(a.sizes) * len(a.apps) * len(configs) * a.reps
    done = sum(1 for p in RAW.glob("wiki-*.json"))
    log(f"plan: {len(a.sizes)} sizes x {len(a.apps)} apps x {len(configs)} configs x {a.reps} reps "
        f"= {total} runs ({done} result files already present)")
    if a.dry_run:
        for c in configs:
            print(c)
        return

    for size in a.sizes:
        log(f"== {size}: preparing storage variants")
        prepare_size(size)
        for rep in range(1, a.reps + 1):
            plan = [(app, c) for app in a.apps for c in configs]
            random.Random(f"{size}-{rep}").shuffle(plan)
            for app, (label, storage, shuffle) in plan:
                run_id = f"{size}_{app}_{label}_r{rep}"
                execute(run_id, app, variant(size, storage), f"/results/out/{run_id}", storage, shuffle,
                        {"kind": "bench", "size": size, "config": label, "rep": rep,
                         "variant_bytes": hdfs_size(variant(size, storage))})
        if not a.keep_variants:
            remaining = [p for p in [f"{size}_{app}_{c[0]}_r{r}" for app in a.apps for c in configs
                                     for r in range(1, a.reps + 1)] if not (RAW / f"{p}.json").exists()]
            if remaining:
                log(f"{size}: {len(remaining)} runs missing, keeping variants for a re-run")
            else:
                for codec in STORAGE_CODECS:
                    hdfs_rm(variant(size, codec))
                log(f"== {size}: done, variants deleted")
    log("matrix finished")


if __name__ == "__main__":
    main()
