#!/usr/bin/env python3
"""Where the compression overhead goes, and why the workloads respond differently.

Reads results/summary/agg.csv (run analyze.py first) and results/codec_bench.json, and prints
markdown tables used in Sections 12 and 13 of docs/report.md:

    ~/usth-data/venv/bin/python experiments/overhead_analysis.py > results/summary/overhead.md

Definitions (all per run, summed over both workers or both executors):
  exec      executor CPU time of the Spark tasks (Spark event log)
  busy      CPU time the two worker VMs were busy (node_exporter: not idle, iowait or steal)
  nonexec   busy - exec: DataNode, kernel I/O and network stack, WireGuard, driver, monitoring
  run       executor run time of the tasks (task wall time summed over tasks)
  offcpu    run - exec: time tasks were running but not on the CPU (waiting on I/O, pipeline, fetch)
With one core per executor and two executors, wall time changes by about (d exec + d offcpu) / 2.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
APPS = ["shufflecopy", "textstats", "fingerprint"]
CONFIGS = ["C1-snappy", "C1-lz4", "C1-gzip", "C1-zstd", "C2-snappy", "C2-lz4", "C2-zstd",
           "C3-snappy", "C3-lz4", "C3-zstd"]
# Codec levels used in the cluster (Section 5.1).
STORAGE_LEVEL = {"snappy": "snappy", "lz4": "lz4", "gzip": "gzip-6", "zstd": "zstd-3"}
SHUFFLE_LEVEL = {"snappy": "snappy", "lz4": "lz4", "zstd": "zstd-1"}
GB = 1e9


def load() -> tuple[pd.DataFrame, dict]:
    a = pd.read_csv(ROOT / "results" / "summary" / "agg.csv")
    a = a.rename(columns={c: c[:-5] for c in a.columns if c.endswith("_mean")})
    a["nonexec"] = a["cluster_cpu_busy_s"] - a["executor_cpu_s"]
    a["offcpu"] = a["executor_run_s"] - a["executor_cpu_s"]
    a["moved_GB"] = (a["disk_bytes"] + a["net_ts_rx_bytes"]) / GB
    # Bytes read from HDFS per run (textstats reads its input twice); not kept in agg.csv.
    runs = pd.read_csv(ROOT / "results" / "summary" / "runs.csv")
    inp = runs.groupby(["app", "size", "config"])["input_bytes"].mean().rename("input_bytes")
    a = a.join(inp, on=["app", "size", "config"])
    bench = json.loads((ROOT / "results" / "codec_bench.json").read_text())
    cost = {r["codec"]: (r["compress_cpu_s_per_GB"], r["decompress_cpu_s_per_GB"])
            for r in bench["results"]}
    return a, cost


def predicted_cpu(c0: pd.Series, config: str, cost: dict) -> float:
    """CPU the codec work should add, from the single-thread benchmark.

    Storage: uncompressed input read (twice for textstats) is decompressed once, uncompressed
    output is compressed once. Shuffle: uncompressed shuffle bytes and spill bytes are each
    compressed once and decompressed once."""
    family, codec = config.split("-")
    pred = 0.0
    if family in ("C1", "C3"):
        comp, decomp = cost[STORAGE_LEVEL[codec]]
        pred += c0["input_bytes"] / GB * decomp + c0["output_bytes_hdfs"] / GB * comp
    if family in ("C2", "C3"):
        comp, decomp = cost[SHUFFLE_LEVEL[codec]]
        pred += (c0["shuffle_bytes_written"] + c0["disk_spilled_bytes"]) / GB * (comp + decomp)
    return pred


def rows_vs_c0(a: pd.DataFrame, cost: dict) -> pd.DataFrame:
    out = []
    for (app, size), g in a.groupby(["app", "size"]):
        g = g.set_index("config")
        c0 = g.loc["C0"]
        for cfg in CONFIGS:
            r = g.loc[cfg]
            d = {k: r[k] - c0[k] for k in ("executor_cpu_s", "nonexec", "cluster_cpu_busy_s",
                                           "offcpu", "duration_s", "executor_run_s")}
            out.append({"app": app, "size": size, "size_bytes": r["size_bytes"], "config": cfg,
                        "pred_cpu": predicted_cpu(c0, cfg, cost), **{f"d_{k}": v for k, v in d.items()},
                        "c0_duration": c0["duration_s"], "c0_offcpu": c0["offcpu"],
                        "c0_run": c0["executor_run_s"], "c0_exec": c0["executor_cpu_s"],
                        "c0_nonexec": c0["nonexec"], "moved_GB": r["moved_GB"],
                        "c0_moved_GB": c0["moved_GB"]})
    return pd.DataFrame(out)


def md(df: pd.DataFrame) -> str:
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "| " + " | ".join("---" for _ in cols) + " |"]
    lines += ["| " + " | ".join(str(v) for v in row) + " |" for row in df.itertuples(index=False)]
    return "\n".join(lines)


def main() -> None:
    a, cost = load()
    d = rows_vs_c0(a, cost)
    big = d[d["size_bytes"] == d["size_bytes"].max()]
    sizes = a.drop_duplicates("size").sort_values("size_bytes")["size"].tolist()

    print("### Executor CPU added: predicted from the codec benchmark vs measured, 2 GiB [s]\n")
    t = big[big.app != "fingerprint"].pivot(index="config", columns="app",
                                             values=["pred_cpu", "d_executor_cpu_s"]).loc[CONFIGS]
    t = pd.DataFrame({
        "Config": CONFIGS,
        "shufflecopy pred / meas": [f"{t.loc[c, ('pred_cpu', 'shufflecopy')]:.1f} / {t.loc[c, ('d_executor_cpu_s', 'shufflecopy')]:+.1f}" for c in CONFIGS],
        "textstats pred / meas": [f"{t.loc[c, ('pred_cpu', 'textstats')]:.1f} / {t.loc[c, ('d_executor_cpu_s', 'textstats')]:+.1f}" for c in CONFIGS],
    })
    print(md(t), "\n")

    print("### Measured / predicted executor CPU added, all sizes (shufflecopy, textstats)\n")
    dd = d[(d.app != "fingerprint")].copy()
    dd["ratio"] = dd["d_executor_cpu_s"] / dd["pred_cpu"]
    r = dd.groupby("config")["ratio"].agg(["min", "median", "max"]).loc[CONFIGS].round(2).reset_index()
    print(md(r), "\n")

    print("### Worker CPU budget vs C0, 2 GiB [s] (exec / outside executors / total)\n")
    rows = []
    for cfg in CONFIGS:
        row = {"Config": cfg}
        for app in APPS:
            x = big[(big.app == app) & (big.config == cfg)].iloc[0]
            row[app] = (f"{x.d_executor_cpu_s:+.0f} / {x.d_nonexec:+.0f} / "
                        f"{x.d_cluster_cpu_busy_s:+.0f}")
        rows.append(row)
    print(md(pd.DataFrame(rows)), "\n")
    c0 = a[(a.config == "C0") & (a.size_bytes == a.size_bytes.max())].set_index("app")
    print("C0 at 2 GiB: exec / nonexec / busy / offcpu / run / duration")
    for app in APPS:
        x = c0.loc[app]
        print(f"  {app}: {x.executor_cpu_s:.1f} / {x.nonexec:.1f} / {x.cluster_cpu_busy_s:.1f} / "
              f"{x.offcpu:.1f} / {x.executor_run_s:.1f} / {x.duration_s:.1f}")
    print()

    print("### CPU outside the executors vs bytes moved (disk + network), linear fit per app and size\n")
    fits = []
    for (app, size), g in a[a.app != "fingerprint"].groupby(["app", "size"]):
        slope, icpt = np.polyfit(g["moved_GB"], g["nonexec"], 1)
        rr = np.corrcoef(g["moved_GB"], g["nonexec"])[0, 1] ** 2
        fits.append({"app": app, "size": size, "s per GB": round(slope, 1),
                     "intercept s": round(icpt, 1), "R2": round(rr, 2)})
    fits = pd.DataFrame(fits)
    fits["o"] = fits["size"].map(sizes.index)
    print(md(fits.sort_values(["app", "o"]).drop(columns="o")), "\n")

    print("### Time decomposition vs C0, 2 GiB [s]: d exec, d off-CPU, (sum)/2, measured d wall\n")
    rows = []
    for cfg in CONFIGS:
        row = {"Config": cfg}
        for app in APPS:
            x = big[(big.app == app) & (big.config == cfg)].iloc[0]
            row[app] = (f"{x.d_executor_cpu_s:+.1f} / {x.d_offcpu:+.1f} / "
                        f"{(x.d_executor_cpu_s + x.d_offcpu) / 2:+.1f} / {x.d_duration_s:+.1f}")
        rows.append(row)
    print(md(pd.DataFrame(rows)), "\n")
    est = (d.d_executor_cpu_s + d.d_offcpu) / 2
    print(f"(d exec + d offcpu)/2 vs d wall over all {len(d)} (app, size, config): "
          f"R2 = {np.corrcoef(est, d.d_duration_s)[0, 1] ** 2:.3f}, "
          f"median |error| = {np.median(np.abs(est - d.d_duration_s)):.1f} s\n")

    print("### Off-CPU task time of C0 and the part compression removes, by size\n")
    rows = []
    for app in APPS:
        for size in sizes:
            g = d[(d.app == app) & (d["size"] == size)].set_index("config")
            x = g.iloc[0]
            rows.append({"app": app, "size": size, "C0 run s": round(x.c0_run, 1),
                         "C0 off-CPU s": round(x.c0_offcpu, 1),
                         "off-CPU share": f"{x.c0_offcpu / x.c0_run:.0%}",
                         "d off-CPU C1-lz4": round(g.loc["C1-lz4", "d_offcpu"], 1),
                         "d exec C1-lz4": round(g.loc["C1-lz4", "d_executor_cpu_s"], 1),
                         "d off-CPU C3-lz4": round(g.loc["C3-lz4", "d_offcpu"], 1),
                         "d exec C3-lz4": round(g.loc["C3-lz4", "d_executor_cpu_s"], 1),
                         "d wall C3-lz4": round(g.loc["C3-lz4", "d_duration_s"], 1)})
    print(md(pd.DataFrame(rows)), "\n")

    print("### Memory and GC at 2 GiB: range over the 11 configurations\n")
    b = a[a.size_bytes == a.size_bytes.max()]
    rows = []
    for app in APPS:
        g = b[b.app == app]
        rows.append({"app": app,
                     "peak memory used, busiest worker [GiB]":
                         f"{g.mem_used_peak_bytes.min() / 2**30:.2f}-{g.mem_used_peak_bytes.max() / 2**30:.2f}",
                     "C0": f"{g[g.config == 'C0'].mem_used_peak_bytes.iloc[0] / 2**30:.2f}",
                     "GC time [s]": f"{g.jvm_gc_s.min():.1f}-{g.jvm_gc_s.max():.1f}",
                     "GC C0": f"{g[g.config == 'C0'].jvm_gc_s.iloc[0]:.1f}"})
    print(md(pd.DataFrame(rows)), "\n")


if __name__ == "__main__":
    main()
