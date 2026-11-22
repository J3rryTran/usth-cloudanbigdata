#!/usr/bin/env python3
"""Analyse the compression study: tidy tables, performance curves and a text summary.

Reads the per-run JSON files written by experiments/run_matrix.py (results/raw/*.json) and the
intrinsic codec benchmark (results/codec_bench.json), and writes

    results/summary/runs.csv      one row per bench run (Spark event-log + per-node Prometheus metrics)
    results/summary/agg.csv       mean / std / n per (size, app, config) + speedup vs C0
    results/summary/prepare.csv   cost and stored size of every storage variant
    results/summary/issues.txt    data-quality report (failed / incomplete runs, outliers, gaps)
    results/figures/figNN_*.png   the performance curves required by section 6 of the brief

It works on partial data (the matrix is filled size by size) and is safe to re-run at any time:
combinations without data are simply left out of the plots.

    ~/usth-data/venv/bin/python experiments/analyze.py              # everything
    ~/usth-data/venv/bin/python experiments/analyze.py --no-figures # tables + summary only
    ~/usth-data/venv/bin/python experiments/analyze.py --pdf        # also write PDF copies of figures
    ~/usth-data/venv/bin/python experiments/analyze.py --drop-outliers

Conventions
  * execution time      = Spark application wall time (event log, metrics.duration_s)
  * CPU consumption     = executor CPU seconds (event log); worker CPU-busy seconds (node exporter) too
  * disk I/O volume     = bytes read + written on the two workers' disks over the run window
  * network traffic     = bytes received on the Tailscale interface, summed over the two workers
  * shuffle exec. time  = summed wall time of the stages that write or read shuffle data
  * error bars          = +-1 standard deviation over repetitions (none when n = 1)
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # headless; never opens a window
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from matplotlib.ticker import FixedLocator, FuncFormatter, NullFormatter, NullLocator  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent

# ------------------------------------------------------------------------------------ vocabulary
APPS = ["shufflecopy", "textstats", "fingerprint"]          # I/O-bound -> balanced -> CPU-bound
WORKLOAD = {"shufflecopy": "I/O-bound", "textstats": "balanced", "fingerprint": "CPU-bound"}
APP_TITLE = {a: f"{a} ({WORKLOAD[a]})" for a in APPS}

CODECS = ["none", "snappy", "lz4", "gzip", "zstd"]
C1 = ["C1-snappy", "C1-lz4", "C1-gzip", "C1-zstd"]
C2 = ["C2-snappy", "C2-lz4", "C2-zstd"]
C3 = ["C3-snappy", "C3-lz4", "C3-zstd"]
CONFIGS = ["C0"] + C1 + C2 + C3
FAMILY_TITLE = {"C0": "C0 no compression", "C1": "C1 storage", "C2": "C2 shuffle", "C3": "C3 storage + shuffle"}

# One colour + marker per codec in every figure (Okabe-Ito hues, colour-blind safe; the marker is the
# secondary encoding so that identity never depends on colour alone). "none"/"off" is neutral grey.
CODEC_COLOR = {"none": "#7f7f7f", "snappy": "#E69F00", "lz4": "#0072B2", "gzip": "#CC79A7", "zstd": "#009E73"}
CODEC_MARKER = {"none": "o", "snappy": "s", "lz4": "^", "gzip": "D", "zstd": "v"}
# Configuration family -> line style (lines) and hatch (bars).
FAMILY_LS = {"C0": "-", "C1": "-", "C2": "--", "C3": ":"}
FAMILY_HATCH = {"C0": "", "C1": "", "C2": "///", "C3": "xxx"}

# Codec levels used in the cluster (Hadoop defaults for storage, Spark default for shuffle zstd).
STORAGE_LEVEL = {"snappy": "snappy", "lz4": "lz4", "gzip": "gzip-6", "zstd": "zstd-3"}
SHUFFLE_LEVEL = {"snappy": "snappy", "lz4": "lz4", "zstd": "zstd-1"}
BENCH_ORDER = ["snappy", "lz4", "gzip-1", "gzip-6", "zstd-1", "zstd-3", "zstd-9"]

GiB, MiB = 2 ** 30, 2 ** 20


def family(config: str) -> str:
    return config.split("-")[0]


def codec_of(config: str) -> str:
    """Codec that identifies a configuration (storage codec for C1/C3, shuffle codec for C2)."""
    return "none" if config == "C0" else config.split("-", 1)[1]


def size_bytes(label: str) -> int | None:
    """wiki-256m -> 256 MiB, wiki-2g -> 2 GiB (in bytes of text)."""
    m = re.fullmatch(r"wiki-(\d+)([kmg])", str(label))
    if not m:
        return None
    return int(m.group(1)) * {"k": 2 ** 10, "m": MiB, "g": GiB}[m.group(2)]


def size_pretty(nbytes: float) -> str:
    return f"{nbytes / GiB:g} GiB" if nbytes >= GiB else f"{nbytes / MiB:g} MiB"


def byte_unit(values) -> tuple[float, str]:
    """Pick a readable binary unit for a set of byte values."""
    v = pd.Series(values, dtype=float).abs().max()
    if not np.isfinite(v) or v == 0:
        return MiB, "MiB"
    for div, name in [(GiB, "GiB"), (MiB, "MiB"), (2 ** 10, "KiB")]:
        if v >= div:
            return div, name
    return 1, "B"


# ------------------------------------------------------------------------------------ loading
def load_json_files(raw: Path, issues: list[str]) -> list[dict]:
    docs = []
    for p in sorted(raw.glob("*.json")):
        try:
            d = json.loads(p.read_text())
        except (json.JSONDecodeError, OSError) as e:  # a file may be half-written by the running matrix
            issues.append(f"unreadable JSON {p.name}: {e}")
            continue
        d["_file"] = p.name
        docs.append(d)
    return docs


def worker_nodes(doc: dict) -> dict[str, dict]:
    """Monitored nodes only (the master has an 'error' entry and is ignored)."""
    nodes = ((doc.get("node") or {}).get("nodes")) or {}
    return {k: v for k, v in nodes.items() if isinstance(v, dict) and "error" not in v}


def node_sum(nodes: dict[str, dict], key: str) -> float:
    vals = [v.get(key) for v in nodes.values() if v.get(key) is not None]
    return float(sum(vals)) if vals else np.nan


def node_mean(nodes: dict[str, dict], key: str) -> float:
    vals = [v.get(key) for v in nodes.values() if v.get(key) is not None]
    return float(np.mean(vals)) if vals else np.nan


def node_max(nodes: dict[str, dict], key: str) -> float:
    vals = [v.get(key) for v in nodes.values() if v.get(key) is not None]
    return float(max(vals)) if vals else np.nan


def flatten(doc: dict) -> dict:
    """One tidy row from a run document (bench or prepare)."""
    m = doc.get("metrics") or {}
    t = m.get("totals") or {}
    nodes = worker_nodes(doc)
    window = ((doc.get("node") or {}).get("window") or {}).get("seconds") or m.get("duration_s") or np.nan
    sb = size_bytes(doc.get("size"))
    config = doc.get("config", "")
    stages = m.get("stages") or []
    row = {
        "run_id": doc.get("run_id"),
        "kind": doc.get("kind"),
        "size": doc.get("size"),
        "size_bytes": sb,
        "size_label": size_pretty(sb) if sb else doc.get("size"),
        "app": doc.get("app"),
        "workload": WORKLOAD.get(doc.get("app"), ""),
        "config": config,
        "family": family(config) if doc.get("kind") == "bench" else "prepare",
        "storage": doc.get("storage"),
        "shuffle": doc.get("shuffle"),
        "rep": doc.get("rep"),
        "app_id": doc.get("app_id"),
        "has_metrics": bool(m),
        "completed": m.get("completed"),
        "failed_tasks": m.get("failed_tasks"),
        "failed_stages": sum(1 for s in stages if s.get("failure")),
        "n_workers_monitored": len(nodes),
        "window_s": window,
        # --- Spark event log
        "duration_s": m.get("duration_s", np.nan),
        "executor_run_s": t.get("executor_run_s", np.nan),
        "executor_cpu_s": t.get("executor_cpu_s", np.nan),
        "jvm_gc_s": t.get("jvm_gc_s", np.nan),
        "input_bytes": t.get("input_bytes", np.nan),
        "output_bytes": t.get("output_bytes", np.nan),
        "shuffle_bytes_written": t.get("shuffle_bytes_written", np.nan),
        "shuffle_bytes_read": t.get("shuffle_bytes_read", np.nan),
        "shuffle_remote_bytes_read": t.get("shuffle_remote_bytes_read", np.nan),
        "shuffle_write_s": t.get("shuffle_write_s", np.nan),
        "shuffle_fetch_wait_s": t.get("shuffle_fetch_wait_s", np.nan),
        "shuffle_io_s": t.get("shuffle_io_s", np.nan),
        "shuffle_stages_wall_s": m.get("shuffle_stages_wall_s", np.nan),
        "disk_spilled_bytes": t.get("disk_spilled_bytes", np.nan),
        "memory_spilled_bytes": t.get("memory_spilled_bytes", np.nan),
        # --- Prometheus, summed (or averaged) over the monitored workers
        "cluster_cpu_busy_s": node_sum(nodes, "cpu_busy_seconds"),
        "cluster_cpu_iowait_s": node_sum(nodes, "cpu_iowait_seconds"),
        "cpu_util_avg_pct": node_mean(nodes, "cpu_util_avg_pct"),
        "disk_read_bytes": node_sum(nodes, "disk_read_bytes"),
        "disk_write_bytes": node_sum(nodes, "disk_write_bytes"),
        "net_ts_rx_bytes": node_sum(nodes, "net_ts_rx_bytes"),
        "net_ts_tx_bytes": node_sum(nodes, "net_ts_tx_bytes"),
        "net_phy_rx_bytes": node_sum(nodes, "net_phy_rx_bytes"),
        "mem_used_peak_bytes": node_max(nodes, "mem_used_peak_bytes"),
        # --- HDFS sizes
        "variant_bytes": doc.get("variant_bytes", np.nan),
        "input_bytes_hdfs": doc.get("input_bytes_hdfs", np.nan),
        "output_bytes_hdfs": doc.get("output_bytes_hdfs", np.nan),
    }
    row["disk_bytes"] = row["disk_read_bytes"] + row["disk_write_bytes"]
    row["disk_Bps"] = row["disk_bytes"] / window if window else np.nan
    row["net_ts_rx_Bps"] = row["net_ts_rx_bytes"] / window if window else np.nan
    row["cpu_per_run"] = row["executor_cpu_s"] / row["executor_run_s"] if row["executor_run_s"] else np.nan
    return row


def build_tables(raw: Path, issues: list[str]) -> tuple[pd.DataFrame, pd.DataFrame]:
    rows = [flatten(d) for d in load_json_files(raw, issues)]
    df = pd.DataFrame(rows)
    if df.empty:
        return df, df
    runs = df[df["kind"] == "bench"].copy()
    prep = df[df["kind"] == "prepare"].copy()

    # A run is usable when its event-log metrics exist and the application completed.
    for _, r in df.iterrows():
        tag = r["run_id"]
        if not r["has_metrics"]:
            issues.append(f"{tag}: no Spark event-log metrics (metrics=null) -> excluded")
        elif r["completed"] is False:
            issues.append(f"{tag}: event log says the application did not complete -> excluded")
        if r["has_metrics"] and (r["failed_tasks"] or 0) > 0:
            issues.append(f"{tag}: {int(r['failed_tasks'])} failed task(s) (retried; run kept)")
        if r["failed_stages"]:
            issues.append(f"{tag}: {int(r['failed_stages'])} failed stage attempt(s)")
        if r["has_metrics"] and r["n_workers_monitored"] < 2:
            issues.append(f"{tag}: only {r['n_workers_monitored']} worker(s) have node metrics")
        if r["kind"] == "bench" and pd.isna(r["variant_bytes"]):
            issues.append(f"{tag}: variant_bytes missing")
    for t in (runs, prep):
        t["valid"] = t["has_metrics"] & (t["completed"] != False) & t["duration_s"].notna()  # noqa: E712
    return runs, prep


def flag_outliers(runs: pd.DataFrame, issues: list[str]) -> pd.DataFrame:
    """Robust outlier flag on duration within each (size, app, config) group (needs n >= 3)."""
    runs = runs.copy()
    runs["outlier"] = False
    for _, g in runs[runs["valid"]].groupby(["size", "app", "config"]):
        if len(g) < 3:
            continue
        med = g["duration_s"].median()
        mad = 1.4826 * (g["duration_s"] - med).abs().median()
        tol = max(3 * mad, 0.15 * med)  # at least 15 % away from the median to count
        bad = (g["duration_s"] - med).abs() > tol
        for idx in g.index[bad]:
            runs.loc[idx, "outlier"] = True
            issues.append(f"{runs.loc[idx, 'run_id']}: duration {runs.loc[idx, 'duration_s']:.1f}s vs "
                          f"group median {med:.1f}s -> outlier")
    return runs


AGG_METRICS = [
    "duration_s", "executor_cpu_s", "executor_run_s", "cpu_per_run", "jvm_gc_s",
    "cluster_cpu_busy_s", "cluster_cpu_iowait_s", "cpu_util_avg_pct",
    "disk_read_bytes", "disk_write_bytes", "disk_bytes", "disk_Bps",
    "net_ts_rx_bytes", "net_ts_tx_bytes", "net_ts_rx_Bps", "net_phy_rx_bytes",
    "shuffle_bytes_written", "shuffle_bytes_read", "shuffle_remote_bytes_read",
    "shuffle_stages_wall_s", "shuffle_io_s", "shuffle_write_s", "shuffle_fetch_wait_s",
    "disk_spilled_bytes", "memory_spilled_bytes", "variant_bytes", "output_bytes_hdfs", "mem_used_peak_bytes",
]


def aggregate(runs: pd.DataFrame, drop_outliers: bool) -> pd.DataFrame:
    keep = runs["valid"] & ~runs["outlier"] if drop_outliers else runs["valid"]
    use = runs[keep]
    if use.empty:
        return pd.DataFrame()
    keys = ["size", "size_bytes", "size_label", "app", "workload", "config", "family", "storage", "shuffle"]
    g = use.groupby(keys, dropna=False)
    agg = g[AGG_METRICS].agg(["mean", "std"])
    agg.columns = [f"{m}_{s}" for m, s in agg.columns]
    agg["n"] = g.size()
    agg = agg.reset_index()

    # Speedup and overheads relative to C0 of the same (size, app).
    base = agg[agg["config"] == "C0"].set_index(["size", "app"])
    def rel(col):
        return agg.apply(lambda r: base[col].get((r["size"], r["app"]), np.nan), axis=1)
    c0_t, c0_ts = rel("duration_s_mean"), rel("duration_s_std").fillna(0)
    agg["speedup_vs_C0"] = c0_t / agg["duration_s_mean"]
    # Propagated 1-sigma uncertainty of a ratio of two means.
    agg["speedup_vs_C0_std"] = agg["speedup_vs_C0"] * np.sqrt(
        (c0_ts / c0_t) ** 2 + (agg["duration_s_std"].fillna(0) / agg["duration_s_mean"]) ** 2)
    for col, name in [("executor_cpu_s_mean", "exec_cpu"), ("cluster_cpu_busy_s_mean", "node_cpu"),
                      ("disk_bytes_mean", "disk"), ("net_ts_rx_bytes_mean", "net")]:
        agg[f"{name}_vs_C0_pct"] = 100 * (agg[col] / rel(col) - 1)
    agg["_order"] = agg["config"].map({c: i for i, c in enumerate(CONFIGS)})
    agg["_app_order"] = agg["app"].map({a: i for i, a in enumerate(APPS)})
    agg = agg.sort_values(["size_bytes", "_app_order", "_order"]).drop(columns=["_order", "_app_order"])
    return agg.reset_index(drop=True)


def prepare_table(prep: pd.DataFrame) -> pd.DataFrame:
    if prep.empty:
        return prep
    p = prep[prep["valid"]].copy()
    p["codec"] = p["storage"]
    p["plain_bytes"] = p["input_bytes_hdfs"]
    p["stored_bytes"] = p["output_bytes_hdfs"]
    p["hdfs_ratio"] = p["plain_bytes"] / p["stored_bytes"]
    p["space_saving_pct"] = 100 * (1 - p["stored_bytes"] / p["plain_bytes"])
    p["level"] = p["codec"].map(STORAGE_LEVEL).fillna("none")
    # Extra cost of writing a compressed variant compared with writing the plain one.
    none = p[p["codec"] == "none"].set_index("size")
    for col in ["duration_s", "executor_cpu_s"]:
        p[f"{col}_vs_none"] = p[col] - p["size"].map(none[col])
    p["_o"] = p["codec"].map({c: i for i, c in enumerate(CODECS)})
    cols = ["size", "size_bytes", "size_label", "codec", "level", "plain_bytes", "stored_bytes", "hdfs_ratio",
            "space_saving_pct", "duration_s", "duration_s_vs_none", "executor_cpu_s", "executor_cpu_s_vs_none",
            "cluster_cpu_busy_s", "disk_read_bytes", "disk_write_bytes", "net_ts_rx_bytes", "run_id"]
    return p.sort_values(["size_bytes", "_o"])[cols].reset_index(drop=True)


def coverage_issues(runs: pd.DataFrame, issues: list[str], reps: int) -> None:
    """Report incomplete (size, app) cells - normal while the matrix is still running."""
    for size, gs in runs.groupby("size"):
        expected = len(APPS) * len(CONFIGS) * reps
        if len(gs) < expected:
            issues.append(f"{size}: {len(gs)}/{expected} bench runs present (matrix incomplete)")


# ------------------------------------------------------------------------------------ plotting helpers
def setup_style() -> None:
    plt.rcParams.update({
        "figure.dpi": 150, "savefig.dpi": 150, "font.size": 10, "axes.titlesize": 11,
        "axes.labelsize": 10, "legend.fontsize": 9, "xtick.labelsize": 9, "ytick.labelsize": 9,
        "axes.grid": True, "grid.color": "#dddddd", "grid.linewidth": 0.6, "axes.axisbelow": True,
        "axes.spines.top": False, "axes.spines.right": False, "lines.linewidth": 2,
        "errorbar.capsize": 3, "savefig.bbox": "tight",
    })


class Ctx:
    """Shared state for the figure functions."""

    def __init__(self, agg, runs, prep, bench, figdir, pdf):
        self.agg, self.runs, self.prep, self.bench = agg, runs, prep, bench
        self.figdir, self.pdf = figdir, pdf
        sizes = set()
        for t in (agg, prep):
            if not t.empty:
                sizes |= set(t["size_bytes"].dropna().astype(int))
        self.sizes = sorted(sizes)
        self.written: list[str] = []

    def save(self, fig, name: str) -> None:
        fig.savefig(self.figdir / f"{name}.png")
        if self.pdf:
            fig.savefig(self.figdir / f"{name}.pdf")
        plt.close(fig)
        self.written.append(f"{name}.png")


def size_axis(ax, sizes: list[int]) -> None:
    """Log2 x axis with one labelled tick per dataset size."""
    ax.set_xscale("log", base=2)
    if sizes:
        ax.set_xticks(sizes, [size_pretty(s) for s in sizes])
        ax.set_xlim(sizes[0] / 1.35, sizes[-1] * 1.35)
    ax.xaxis.set_minor_locator(NullLocator())
    ax.set_xlabel("dataset size (text, log2 scale)")


def config_style(config: str) -> dict:
    c = codec_of(config)
    return dict(color=CODEC_COLOR[c], marker=CODEC_MARKER[c], ls=FAMILY_LS[family(config)],
                markersize=7, markeredgecolor="white", markeredgewidth=0.8)


def mean_std_cols(agg: pd.DataFrame, col: str) -> tuple[str, str | None]:
    """Column names of the mean and std of a metric (derived metrics such as speedup_vs_C0 have no
    _mean suffix; their std, when available, is <col>_std)."""
    mean = f"{col}_mean" if f"{col}_mean" in agg.columns else col
    std = f"{col}_std" if f"{col}_std" in agg.columns else None
    return mean, std


def series(agg: pd.DataFrame, app: str, config: str, col: str, scale: float = 1.0):
    """x, y, yerr arrays for one line (rows sorted by size); None when no data."""
    mcol, scol = mean_std_cols(agg, col)
    d = agg[(agg["app"] == app) & (agg["config"] == config)].dropna(subset=[mcol])
    if d.empty:
        return None
    d = d.sort_values("size_bytes")
    err = d[scol].fillna(0).to_numpy() / scale if scol else np.zeros(len(d))
    return d["size_bytes"].to_numpy(), d[mcol].to_numpy() / scale, err


def plot_lines(ax, agg, app, configs, col, scale=1.0, label_fn=None) -> int:
    """Plot one line (+-1 std error bars) per configuration; returns the number of lines drawn."""
    drawn = 0
    for cfg in configs:
        s = series(agg, app, cfg, col, scale)
        if s is None:
            continue
        x, y, e = s
        ax.errorbar(x, y, yerr=e, label=label_fn(cfg) if label_fn else cfg, **config_style(cfg))
        drawn += 1
    return drawn


def no_data(ax, text="no data yet") -> None:
    ax.text(0.5, 0.5, text, transform=ax.transAxes, ha="center", va="center", color="#888888")


def legend_below(fig, handles, labels, ncol=None) -> None:
    if handles:
        fig.legend(handles, labels, loc="lower center", ncol=ncol or min(len(labels), 6),
                   frameon=False, bbox_to_anchor=(0.5, -0.01))


def unique_legend(axes) -> tuple[list, list]:
    seen, hs, ls = set(), [], []
    for ax in np.ravel(axes):
        for h, l in zip(*ax.get_legend_handles_labels()):
            if l not in seen:
                seen.add(l)
                hs.append(h)
                ls.append(l)
    # Stable order: configurations in matrix order, sizes / other labels as first seen.
    rank = {c: i for i, c in enumerate(CONFIGS + [STORAGE_LEVEL.get(c, c) for c in CODECS])}
    order = sorted(range(len(ls)), key=lambda i: rank.get(ls[i], len(rank) + i))
    return [hs[i] for i in order], [ls[i] for i in order]


def metric_vs_size(ctx: Ctx, name: str, title: str, rows: list[tuple], ylim0=True) -> None:
    """Generic grid: one row per (metric, configs, ylabel, unit-kind), one column per application.

    unit-kind is "s" (seconds, no scaling), "bytes" (auto binary unit), "Bps" (MB/s), or "pct".
    """
    agg = ctx.agg
    fig, axes = plt.subplots(len(rows), len(APPS), figsize=(4.3 * len(APPS), 3.3 * len(rows) + 0.6),
                             squeeze=False)
    for i, (col, configs, ylabel, kind) in enumerate(rows):
        for j, app in enumerate(APPS):
            ax = axes[i, j]
            scale, unit = 1.0, {"s": "s", "pct": "%", "Bps": "MB/s", "x": "x"}.get(kind, "")
            if kind == "bytes":
                sub = agg[(agg["app"] == app) & agg["config"].isin(configs)] if not agg.empty else agg
                scale, unit = byte_unit(sub[mean_std_cols(agg, col)[0]] if not sub.empty else [])
            elif kind == "Bps":
                scale = 1e6
            n = plot_lines(ax, agg, app, configs, col, scale) if not agg.empty else 0
            if not n:
                no_data(ax)
            size_axis(ax, ctx.sizes)
            ax.set_ylabel(f"{ylabel} [{unit}]")
            if i == 0:
                ax.set_title(APP_TITLE[app])
            if i < len(rows) - 1:
                ax.set_xlabel("")
            if ylim0 and kind != "pct":
                ax.set_ylim(bottom=0)
            if kind == "pct":
                ax.axhline(0, color="#444444", lw=0.8)
            if kind == "x":
                ax.axhline(1, color="#444444", lw=0.8, ls="--")
    fig.suptitle(title, y=1.0)
    fig.tight_layout(rect=(0, 0.06, 1, 0.98))
    legend_below(fig, *unique_legend(axes))
    ctx.save(fig, name)


# ------------------------------------------------------------------------------------ figures
def fig01(ctx):
    metric_vs_size(ctx, "fig01_time_vs_size_storage",
                   "Execution time vs dataset size - storage compression (C1, shuffle uncompressed)",
                   [("duration_s", ["C0"] + C1, "execution time", "s")])


def fig02(ctx):
    metric_vs_size(ctx, "fig02_time_vs_size_shuffle",
                   "Execution time vs dataset size - shuffle compression (C2, storage uncompressed)",
                   [("duration_s", ["C0"] + C2, "execution time", "s")])


def fig03(ctx):
    metric_vs_size(ctx, "fig03_cpu_vs_size",
                   "Executor CPU consumption vs dataset size (grey = C0 baseline)",
                   [("executor_cpu_s", ["C0"] + C1, "executor CPU, C1 storage", "s"),
                    ("executor_cpu_s", ["C0"] + C2, "executor CPU, C2 shuffle", "s"),
                    ("executor_cpu_s", ["C0"] + C3, "executor CPU, C3 both", "s")])
    # Overhead in percent of C0, for executor CPU and for whole-worker CPU (incl. HDFS datanode, OS).
    metric_vs_size(ctx, "fig03b_cpu_overhead_vs_size",
                   "CPU overhead of compression relative to C0 (positive = more CPU than uncompressed)",
                   [("exec_cpu_vs_C0_pct", C1 + C2 + C3, "executor CPU vs C0", "pct"),
                    ("node_cpu_vs_C0_pct", C1 + C2 + C3, "worker CPU-busy vs C0", "pct")], ylim0=False)


def fig04(ctx):
    metric_vs_size(ctx, "fig04_disk_vs_size_storage",
                   "Worker disk I/O vs dataset size - storage compression (C1)",
                   [("disk_bytes", ["C0"] + C1, "disk read + write", "bytes"),
                    ("disk_Bps", ["C0"] + C1, "avg disk throughput", "Bps")])


def fig05(ctx):
    metric_vs_size(ctx, "fig05_network_vs_size_shuffle",
                   "Network traffic vs dataset size - shuffle compression (C2)",
                   [("net_ts_rx_bytes", ["C0"] + C2, "network rx (Tailscale)", "bytes"),
                    ("shuffle_bytes_written", ["C0"] + C2, "shuffle bytes written", "bytes"),
                    ("net_ts_rx_Bps", ["C0"] + C2, "avg network throughput", "Bps")])


def fig11(ctx):
    metric_vs_size(ctx, "fig11_shuffle_time_vs_size",
                   "Shuffle execution time vs dataset size - shuffle compression (C2)",
                   [("shuffle_stages_wall_s", ["C0"] + C2, "wall time of shuffle stages", "s"),
                    ("shuffle_io_s", ["C0"] + C2, "shuffle write + fetch-wait", "s")])


def fig13(ctx):
    metric_vs_size(ctx, "fig13_speedup_vs_size",
                   "Speedup vs C0 as the dataset grows (>1 = faster than uncompressed)",
                   [("speedup_vs_C0", C1, "speedup, C1 storage", "x"),
                    ("speedup_vs_C0", C2, "speedup, C2 shuffle", "x"),
                    ("speedup_vs_C0", C3, "speedup, C3 both", "x")], ylim0=False)


def _bench_df(ctx) -> pd.DataFrame:
    res = (ctx.bench or {}).get("results") or []
    b = pd.DataFrame(res)
    if b.empty:
        return b
    b["family"] = b["codec"].str.split("-").str[0]
    b["_o"] = b["codec"].map({c: i for i, c in enumerate(BENCH_ORDER)}).fillna(99)
    gb = b["input_bytes"] / 1e9
    # std of throughput / CPU-per-GB derived from the std of the timings (first-order propagation)
    b["compress_MBps_std"] = b["compress_MBps"] * b["compress_wall_s_std"] / b["compress_wall_s"]
    b["decompress_MBps_std"] = b["decompress_MBps"] * b["decompress_wall_s_std"] / b["decompress_wall_s"]
    b["compress_cpu_s_per_GB_std"] = b["compress_cpu_s_std"] / gb
    b["decompress_cpu_s_per_GB_std"] = b["decompress_cpu_s_std"] / gb
    return b.sort_values("_o").reset_index(drop=True)


def shuffle_ratio(ctx) -> dict[str, tuple[float, float]]:
    """Achieved shuffle compression ratio: C0 / C2-x shuffle bytes written (shufflecopy, all sizes)."""
    agg = ctx.agg
    out = {}
    if agg.empty:
        return out
    a = agg[agg["app"] == "shufflecopy"]
    c0 = a[a["config"] == "C0"].set_index("size")["shuffle_bytes_written_mean"]
    for codec in SHUFFLE_LEVEL:
        c = a[a["config"] == f"C2-{codec}"].set_index("size")["shuffle_bytes_written_mean"]
        r = (c0 / c).dropna()
        if len(r):
            out[SHUFFLE_LEVEL[codec]] = (float(r.mean()), float(r.std()) if len(r) > 1 else 0.0)
    return out


def fig06(ctx):
    b = _bench_df(ctx)
    fig, ax = plt.subplots(figsize=(10, 4.6))
    if b.empty:
        no_data(ax, "codec_bench.json missing")
        ctx.save(fig, "fig06_ratio_vs_codec")
        return
    algos = list(b["codec"])
    hdfs = {}
    if not ctx.prep.empty:
        for codec, g in ctx.prep[ctx.prep["codec"] != "none"].groupby("codec"):
            r = g["hdfs_ratio"].dropna()
            hdfs[STORAGE_LEVEL[codec]] = (r.mean(), r.std() if len(r) > 1 else 0.0, len(r))
    shuf = shuffle_ratio(ctx)
    sources = [("intrinsic (single-thread, 256 MiB sample)", ""), ("HDFS storage variant (prepare runs)", "///"),
               ("Spark shuffle, shufflecopy (C0 / C2 bytes)", "...")]
    w = 0.27
    x = np.arange(len(algos))
    for k, (label, hatch) in enumerate(sources):
        for i, algo in enumerate(algos):
            fam = algo.split("-")[0]
            if k == 0:
                v, e = float(b.loc[i, "ratio"]), 0.0
            elif k == 1 and algo in hdfs:
                v, e = hdfs[algo][0], hdfs[algo][1]
            elif k == 2 and algo in shuf:
                v, e = shuf[algo]
            else:
                continue
            xi = x[i] + (k - 1) * w
            ax.bar(xi, v, w * 0.92, yerr=e if e else None, color=CODEC_COLOR[fam], hatch=hatch,
                   edgecolor="white" if not hatch else "#333333", linewidth=0.6, alpha=1.0 if k == 0 else 0.75)
            ax.text(xi, v + (e or 0) + 0.04, f"{v:.2f}", ha="center", va="bottom", fontsize=7.5)
    ax.set_xticks(x, algos)
    ax.set_xlabel("algorithm (level)")
    ax.set_ylabel("compression ratio [uncompressed / compressed]")
    ax.axhline(1, color="#444444", lw=0.8)
    ax.set_title("Compression ratio per algorithm - intrinsic vs achieved in the cluster\n"
                 "(Hadoop storage uses gzip-6 and zstd-3; Spark shuffle zstd uses level 1)")
    handles = [Patch(facecolor="#bbbbbb", hatch=h, edgecolor="#333333" if h else "white", label=l)
               for l, h in sources]
    ax.legend(handles=handles, loc="upper left", frameon=False)
    ax.set_ylim(0, max(b["ratio"].max(), *(v[0] for v in hdfs.values()), *(v[0] for v in shuf.values()))
                * 1.18)
    ctx.save(fig, "fig06_ratio_vs_codec")


def log_axis(ax, ticks) -> None:
    """Log y axis labelled with plain numbers at the given ticks."""
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(FixedLocator(ticks))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
    ax.yaxis.set_minor_formatter(NullFormatter())


def fig07(ctx):
    b = _bench_df(ctx)
    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.6))
    if b.empty:
        for ax in axes:
            no_data(ax, "codec_bench.json missing")
        ctx.save(fig, "fig07_codec_tradeoff")
        return
    ax = axes[0]
    for _, r in b.iterrows():
        c, m = CODEC_COLOR[r["family"]], CODEC_MARKER[r["family"]]
        ax.errorbar(r["ratio"], r["compress_MBps"], yerr=r["compress_MBps_std"], color=c, marker=m,
                    markersize=9, markeredgecolor="white", ls="none")
        ax.errorbar(r["ratio"], r["decompress_MBps"], yerr=r["decompress_MBps_std"], color=c, marker=m,
                    markersize=9, markerfacecolor="white", markeredgewidth=1.6, ls="none")
        ax.plot([r["ratio"]] * 2, [r["compress_MBps"], r["decompress_MBps"]], color=c, lw=0.8, alpha=0.6)
        # snappy and lz4 sit at the same ratio: push their labels apart vertically
        dy = {"snappy": -11, "lz4": 4}.get(r["codec"], -3)
        ax.annotate(r["codec"], (r["ratio"], r["compress_MBps"]), xytext=(7, dy), textcoords="offset points",
                    fontsize=8)
    log_axis(ax, [20, 50, 100, 200, 500, 1000, 2000])
    ax.set_xlabel("compression ratio [uncompressed / compressed]")
    ax.set_ylabel("throughput, single thread [MB/s, log]")
    ax.set_title("Throughput vs ratio (filled = compress, hollow = decompress)")
    ax = axes[1]
    for _, r in b.iterrows():
        c, m = CODEC_COLOR[r["family"]], CODEC_MARKER[r["family"]]
        tot = r["compress_cpu_s_per_GB"] + r["decompress_cpu_s_per_GB"]
        err = math.hypot(r["compress_cpu_s_per_GB_std"], r["decompress_cpu_s_per_GB_std"])
        ax.errorbar(r["ratio"], tot, yerr=err, color=c, marker=m, markersize=9, markeredgecolor="white", ls="none")
        ax.annotate(r["codec"], (r["ratio"], tot), xytext=(6, 2), textcoords="offset points", fontsize=8)
    log_axis(ax, [1, 2, 3, 5, 10, 20, 50, 100])
    ax.set_xlabel("compression ratio [uncompressed / compressed]")
    ax.set_ylabel("CPU cost, compress + decompress [CPU s / GB, log]")
    ax.set_title("CPU cost vs ratio (lower-right = better trade-off)")
    handles = [Line2D([], [], color=CODEC_COLOR[f], marker=CODEC_MARKER[f], ls="none", markersize=8, label=f)
               for f in ["snappy", "lz4", "gzip", "zstd"]]
    fig.legend(handles=handles, loc="lower center", ncol=4, frameon=False, bbox_to_anchor=(0.5, -0.02))
    fig.suptitle("Intrinsic codec trade-off (results/codec_bench.json, error bars = +-1 std over 5 repeats)")
    fig.tight_layout(rect=(0, 0.06, 1, 1))
    ctx.save(fig, "fig07_codec_tradeoff")


# Bar layout for "time vs configuration": groups = codec, bars inside a group = family.
GROUPS = [("none", ["C0"]), ("snappy", ["C1-snappy", "C2-snappy", "C3-snappy"]),
          ("lz4", ["C1-lz4", "C2-lz4", "C3-lz4"]), ("gzip", ["C1-gzip"]),
          ("zstd", ["C1-zstd", "C2-zstd", "C3-zstd"])]


def config_bars(ax, d: pd.DataFrame, col="duration_s") -> None:
    """Grouped bars of `col` for one (size, app) slice; dashed line = C0 mean."""
    d = d.set_index("config")
    pos, ticks, labels = 0.0, [], []
    for codec, cfgs in GROUPS:
        start = pos
        for cfg in cfgs:
            if cfg in d.index:
                r = d.loc[cfg]
                ax.bar(pos, r[f"{col}_mean"], 0.85, yerr=r[f"{col}_std"] if r["n"] > 1 else None,
                       color=CODEC_COLOR[codec], hatch=FAMILY_HATCH[family(cfg)],
                       edgecolor="white" if family(cfg) in ("C0", "C1") else "#333333", linewidth=0.6)
            pos += 1
        ticks.append((start + pos - 1) / 2)
        labels.append(codec)
        pos += 0.6
    if "C0" in d.index:
        ax.axhline(d.loc["C0", f"{col}_mean"], color="#444444", ls="--", lw=0.9)
    ax.set_xticks(ticks, labels)
    ax.set_xlim(-0.6, pos - 1.0)  # keep every slot visible even when some bars are still missing
    ax.grid(axis="x", visible=False)


def family_patches(families=("C1", "C2", "C3")) -> list:
    """Legend entries for the hatch that encodes the configuration family (colour encodes the codec)."""
    return [Patch(facecolor="#e6e6e6", hatch=FAMILY_HATCH[f], edgecolor="#333333", label=FAMILY_TITLE[f])
            for f in families]


def family_legend() -> list:
    return ([Patch(facecolor=CODEC_COLOR["none"], label=FAMILY_TITLE["C0"])] + family_patches()
            + [Line2D([], [], color="#444444", ls="--", lw=0.9, label="C0 mean")])


def largest_size_with(agg: pd.DataFrame, apps: list[str]) -> int | None:
    """Largest size at which every given app has a C0 mean (falls back to the largest size with data)."""
    if agg.empty:
        return None
    ok = [s for s, g in agg.groupby("size_bytes")
          if all(((g["app"] == a) & (g["config"] == "C0")).any() for a in apps)]
    return int(max(ok)) if ok else int(agg["size_bytes"].max())


def fig08(ctx):
    agg = ctx.agg
    fig, axes = plt.subplots(1, len(APPS), figsize=(4.6 * len(APPS), 4.2), squeeze=False)
    for j, app in enumerate(APPS):
        ax = axes[0, j]
        sb = largest_size_with(agg, [app])
        d = agg[(agg["app"] == app) & (agg["size_bytes"] == sb)] if sb else pd.DataFrame()
        if d.empty:
            no_data(ax)
            ax.set_title(APP_TITLE[app])
            continue
        config_bars(ax, d)
        ax.set_title(f"{APP_TITLE[app]} - {size_pretty(sb)}")
        ax.set_xlabel("codec (bars: C1 / C2 / C3)")
        ax.set_ylabel("execution time [s]")
    fig.suptitle("Execution time per compression configuration, largest dataset size available")
    fig.tight_layout(rect=(0, 0.07, 1, 0.98))
    fig.legend(handles=family_legend(), loc="lower center", ncol=5, frameon=False, bbox_to_anchor=(0.5, -0.01))
    ctx.save(fig, "fig08_time_vs_config")

    # Faceted version: one row per size, one column per app.
    if agg.empty:
        return
    sizes = sorted(agg["size_bytes"].unique())
    fig, axes = plt.subplots(len(sizes), len(APPS), figsize=(4.6 * len(APPS), 3.0 * len(sizes) + 0.8),
                             squeeze=False)
    for i, sb in enumerate(sizes):
        for j, app in enumerate(APPS):
            ax = axes[i, j]
            d = agg[(agg["app"] == app) & (agg["size_bytes"] == sb)]
            if d.empty:
                no_data(ax)
            else:
                config_bars(ax, d)
            ax.set_title(f"{APP_TITLE[app]} - {size_pretty(sb)}", fontsize=10)
            ax.set_ylabel("execution time [s]")
    fig.suptitle("Execution time per compression configuration and dataset size")
    fig.tight_layout(rect=(0, 0.05, 1, 0.98))
    fig.legend(handles=family_legend(), loc="lower center", ncol=5, frameon=False, bbox_to_anchor=(0.5, -0.0))
    ctx.save(fig, "fig08b_time_vs_config_by_size")


def fig09(ctx):
    agg = ctx.agg
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.6), gridspec_kw={"width_ratios": [1, 2.6]})
    sb = largest_size_with(agg, APPS)
    d = agg[agg["size_bytes"] == sb] if sb else pd.DataFrame()
    ax = axes[0]
    x = np.arange(len(APPS))
    if not d.empty:
        c0 = d[d["config"] == "C0"].set_index("app")
        for i, app in enumerate(APPS):
            if app in c0.index:
                r = c0.loc[app]
                ax.bar(i, r["duration_s_mean"], 0.6, yerr=r["duration_s_std"] if r["n"] > 1 else None,
                       color=CODEC_COLOR["none"])
    else:
        no_data(ax)
    ax.set_xticks(x, [f"{a}\n{WORKLOAD[a]}" for a in APPS])
    ax.set_ylabel("execution time, C0 [s]")
    ax.set_title("Baseline (C0) execution time")
    ax.grid(axis="x", visible=False)

    ax = axes[1]
    cfgs = C1 + C2 + C3
    w = 0.85 / len(cfgs)
    for k, cfg in enumerate(cfgs):
        for i, app in enumerate(APPS):
            r = d[(d["app"] == app) & (d["config"] == cfg)] if not d.empty else d
            if r.empty or pd.isna(r["speedup_vs_C0"].iloc[0]):
                continue
            r = r.iloc[0]
            fam, codec = family(cfg), codec_of(cfg)
            ax.bar(i - 0.425 + (k + 0.5) * w, r["speedup_vs_C0"], w * 0.9,
                   yerr=r["speedup_vs_C0_std"] if r["n"] > 1 else None, color=CODEC_COLOR[codec],
                   hatch=FAMILY_HATCH[fam], edgecolor="white" if fam == "C1" else "#333333", linewidth=0.5,
                   error_kw={"capsize": 1.5, "elinewidth": 0.8})
    ax.axhline(1, color="#444444", ls="--", lw=0.9)
    ax.set_xticks(x, [f"{a}\n{WORKLOAD[a]}" for a in APPS])
    ax.set_ylabel("speedup vs C0 [x]  (>1 = faster)")
    ax.set_title("Speedup of each configuration (bars ordered C1, C2, C3; colour = codec)")
    ax.grid(axis="x", visible=False)
    vals = d["speedup_vs_C0"].dropna() if not d.empty else pd.Series(dtype=float)
    if len(vals):
        ax.set_ylim(min(0.8, vals.min() * 0.95), max(1.2, vals.max() * 1.05))
    else:
        no_data(ax)
    codec_h = [Patch(facecolor=CODEC_COLOR[c], label=c) for c in ["snappy", "lz4", "gzip", "zstd"]]
    fam_h = family_patches()
    fig.legend(handles=codec_h + fam_h, loc="lower center", ncol=7, frameon=False, bbox_to_anchor=(0.5, -0.03))
    fig.suptitle(f"Execution time vs workload type - {size_pretty(sb) if sb else 'n/a'}")
    fig.tight_layout(rect=(0, 0.07, 1, 0.98))
    ctx.save(fig, "fig09_time_vs_workload")


def fig10(ctx):
    """Workload characterisation from C0 runs: CPU share, disk and network per GB of input."""
    runs = ctx.runs
    c0 = runs[(runs["config"] == "C0") & runs["valid"]].copy() if not runs.empty else runs
    panels = [("cpu_per_run", "executor CPU time / run time [-]", 1.0, "1 = pure CPU, low = waiting on I/O"),
              ("disk_per_gb", "worker disk read+write per GiB input [GiB]", 1.0, ""),
              ("net_per_gb", "network rx per GiB input [GiB]", 1.0, "Tailscale, both workers"),
              ("cpu_util_avg_pct", "worker CPU utilisation [%]", 1.0, "mean over workers and run")]
    if not c0.empty:
        inp = c0["variant_bytes"].fillna(c0["input_bytes"])
        c0["disk_per_gb"] = c0["disk_bytes"] / inp
        c0["net_per_gb"] = c0["net_ts_rx_bytes"] / inp
    sizes = sorted(c0["size_bytes"].dropna().unique()) if not c0.empty else []
    # Sizes are ordered -> one sequential hue, light to dark.
    shades = plt.cm.Blues(np.linspace(0.4, 0.9, max(len(sizes), 1)))
    fig, axes = plt.subplots(1, len(panels), figsize=(4.0 * len(panels), 4.2))
    for ax, (col, ylabel, _, note) in zip(axes, panels):
        if c0.empty:
            no_data(ax)
        else:
            w = 0.8 / max(len(sizes), 1)
            for k, sb in enumerate(sizes):
                for i, app in enumerate(APPS):
                    v = c0[(c0["app"] == app) & (c0["size_bytes"] == sb)][col].dropna()
                    if v.empty:
                        continue
                    ax.bar(i - 0.4 + (k + 0.5) * w, v.mean(), w * 0.9, yerr=v.std() if len(v) > 1 else None,
                           color=shades[k], label=size_pretty(sb))
        ax.set_xticks(range(len(APPS)), [f"{a}\n{WORKLOAD[a]}" for a in APPS], fontsize=8.5)
        ax.set_ylabel(ylabel)
        if note:
            ax.set_title(note, fontsize=9, color="#555555")
        ax.grid(axis="x", visible=False)
    fig.suptitle("Workload characterisation (C0, no compression)")
    fig.tight_layout(rect=(0, 0.07, 1, 0.98))
    legend_below(fig, *unique_legend(axes))
    ctx.save(fig, "fig10_workload_characterisation")


def fig12(ctx):
    p = ctx.prep
    panels = [("duration_s", "write time [s]", 1.0), ("executor_cpu_s", "executor CPU [s]", 1.0),
              ("stored_bytes", "stored size in HDFS [GiB]", GiB)]
    fig, axes = plt.subplots(1, len(panels), figsize=(4.4 * len(panels), 4.0))
    for ax, (col, ylabel, scale) in zip(axes, panels):
        if p.empty:
            no_data(ax)
        for codec in CODECS:
            d = p[p["codec"] == codec].sort_values("size_bytes") if not p.empty else p
            if d.empty:
                continue
            ax.plot(d["size_bytes"], d[col] / scale, color=CODEC_COLOR[codec], marker=CODEC_MARKER[codec],
                    markersize=7, markeredgecolor="white", label=STORAGE_LEVEL.get(codec, "none"))
        size_axis(ax, ctx.sizes)
        ax.set_ylabel(ylabel)
        ax.set_ylim(bottom=0)
    fig.suptitle("Cost of writing each storage variant in the cluster (prepare runs, n = 1 per point)")
    fig.tight_layout(rect=(0, 0.07, 1, 0.98))
    legend_below(fig, *unique_legend(axes))
    ctx.save(fig, "fig12_prepare_cost")


# ------------------------------------------------------------------------------------ text summary
def text_summary(agg: pd.DataFrame, prep: pd.DataFrame, runs: pd.DataFrame) -> str:
    out = []
    nvalid = int(runs["valid"].sum()) if not runs.empty else 0
    out.append(f"bench runs: {len(runs)} files, {nvalid} usable; prepare runs: {len(prep)}")
    if not prep.empty:
        out.append("\nHDFS storage variants (ratio = plain / stored, extra write time vs plain write):")
        for _, r in prep.iterrows():
            out.append(f"  {r['size_label']:>8} {r['codec']:<7} ratio {r['hdfs_ratio']:5.2f}  "
                       f"write {r['duration_s']:6.1f}s ({r['duration_s_vs_none']:+5.1f}s)  "
                       f"exec CPU {r['executor_cpu_s']:6.1f}s ({r['executor_cpu_s_vs_none']:+5.1f}s)")
    if agg.empty:
        out.append("\nno aggregated bench data yet")
        return "\n".join(out)
    out.append("\nBest / worst configuration by mean execution time (speedup vs C0 of same size & app):")
    for (sb, app), g in agg.groupby(["size_bytes", "app"], sort=True):
        g = g.dropna(subset=["duration_s_mean"])
        if g.empty:
            continue
        best, worst = g.loc[g["duration_s_mean"].idxmin()], g.loc[g["duration_s_mean"].idxmax()]
        c0 = g[g["config"] == "C0"]
        c0s = f"C0 {c0['duration_s_mean'].iloc[0]:6.1f}s" if not c0.empty else "C0    n/a"

        def fmt(r):
            sp = f"x{r['speedup_vs_C0']:.2f}" if pd.notna(r["speedup_vs_C0"]) else "x n/a"
            return f"{r['config']:<9} {r['duration_s_mean']:6.1f}s {sp}"
        out.append(f"  {size_pretty(sb):>8} {app:<11} [{len(g):2d}/{len(CONFIGS)} configs, "
                   f"n={int(g['n'].min())}-{int(g['n'].max())}] {c0s} | best {fmt(best)} | worst {fmt(worst)}")
    return "\n".join(out)


# ------------------------------------------------------------------------------------ main
def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--results", type=Path, default=ROOT / "results",
                    help="results directory holding raw/ and codec_bench.json (default: %(default)s)")
    ap.add_argument("--reps", type=int, default=3, help="planned repetitions, for the coverage report")
    ap.add_argument("--drop-outliers", action="store_true", help="exclude flagged duration outliers from agg")
    ap.add_argument("--no-figures", action="store_true", help="only write the CSV tables and the summary")
    ap.add_argument("--pdf", action="store_true", help="also save every figure as PDF")
    a = ap.parse_args()

    res = a.results
    figdir, sumdir = res / "figures", res / "summary"
    sumdir.mkdir(parents=True, exist_ok=True)
    issues: list[str] = []

    runs, prep_raw = build_tables(res / "raw", issues)
    if runs.empty and prep_raw.empty:
        sys.exit(f"no run files in {res / 'raw'}")
    if not runs.empty:
        runs = flag_outliers(runs, issues)
        coverage_issues(runs, issues, a.reps)
        runs["_o"] = runs["config"].map({c: i for i, c in enumerate(CONFIGS)})
        runs = runs.sort_values(["size_bytes", "app", "_o", "rep"]).drop(columns="_o")
    agg = aggregate(runs, a.drop_outliers) if not runs.empty else pd.DataFrame()
    prep = prepare_table(prep_raw)

    run_cols = ["size", "size_bytes", "size_label", "app", "workload", "config", "family", "storage", "shuffle",
                "rep", "valid", "outlier", "duration_s", "executor_cpu_s", "executor_run_s", "cpu_per_run",
                "jvm_gc_s", "cluster_cpu_busy_s", "cluster_cpu_iowait_s", "cpu_util_avg_pct",
                "disk_read_bytes", "disk_write_bytes", "disk_bytes", "disk_Bps",
                "net_ts_rx_bytes", "net_ts_tx_bytes", "net_ts_rx_Bps", "net_phy_rx_bytes",
                "shuffle_bytes_written", "shuffle_bytes_read", "shuffle_remote_bytes_read",
                "shuffle_stages_wall_s", "shuffle_io_s", "shuffle_write_s", "shuffle_fetch_wait_s",
                "disk_spilled_bytes", "memory_spilled_bytes", "mem_used_peak_bytes", "input_bytes",
                "variant_bytes", "output_bytes_hdfs", "failed_tasks", "n_workers_monitored", "window_s",
                "run_id", "app_id"]
    if not runs.empty:
        runs[run_cols].to_csv(sumdir / "runs.csv", index=False)
    if not agg.empty:
        agg.to_csv(sumdir / "agg.csv", index=False, float_format="%.6g")
    if not prep.empty:
        prep.to_csv(sumdir / "prepare.csv", index=False, float_format="%.6g")
    (sumdir / "issues.txt").write_text("\n".join(issues) + "\n" if issues else "no issues found\n")

    bench_path = res / "codec_bench.json"
    bench = json.loads(bench_path.read_text()) if bench_path.exists() else None

    if not a.no_figures:
        figdir.mkdir(parents=True, exist_ok=True)
        setup_style()
        ctx = Ctx(agg, runs, prep, bench, figdir, a.pdf)
        for f in (fig01, fig02, fig03, fig04, fig05, fig06, fig07, fig08, fig09, fig10, fig11, fig12, fig13):
            try:
                f(ctx)
            except Exception as e:  # one broken figure must not stop the others
                plt.close("all")
                print(f"WARNING: {f.__name__} failed: {type(e).__name__}: {e}", file=sys.stderr)
        print(f"figures: {len(ctx.written)} written to {figdir}")

    print(text_summary(agg, prep, runs))
    print(f"\ndata-quality notes ({len(issues)}), see {sumdir / 'issues.txt'}:")
    for line in issues[:20]:
        print("  " + line)
    if len(issues) > 20:
        print(f"  ... {len(issues) - 20} more")


if __name__ == "__main__":
    main()
