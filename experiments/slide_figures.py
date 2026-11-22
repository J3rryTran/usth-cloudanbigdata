#!/usr/bin/env python3
"""Figures for the oral presentation (docs/slides/main.tex).

The report figures (analyze.py) show every configuration; these show only the comparison a
slide claims, with large text and one row of panels. Reads results/summary/agg.csv, so run
analyze.py first:

    ~/usth-data/venv/bin/python experiments/analyze.py --no-figures
    ~/usth-data/venv/bin/python experiments/slide_figures.py

Writes results/figures/slides/s*.png.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from matplotlib.colors import TwoSlopeNorm  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
AGG = ROOT / "results" / "summary" / "agg.csv"
OUT = ROOT / "results" / "figures" / "slides"

APPS = [("shufflecopy", "I/O-bound"), ("textstats", "balanced"), ("fingerprint", "CPU-bound")]
CODEC_COLOR = {"none": "#7F7F7F", "snappy": "#E69F00", "lz4": "#0072B2", "gzip": "#CC79A7", "zstd": "#009E73"}
CODEC_MARKER = {"none": "o", "snappy": "s", "lz4": "^", "gzip": "D", "zstd": "v"}
C1 = ["C1-snappy", "C1-lz4", "C1-gzip", "C1-zstd"]
C2 = ["C2-snappy", "C2-lz4", "C2-zstd"]
C3 = ["C3-snappy", "C3-lz4", "C3-zstd"]
SLIDE_W = 13.0  # inches; a 16:9 slide is 13.33 in wide

plt.rcParams.update({
    "font.size": 15, "axes.titlesize": 17, "axes.labelsize": 15, "xtick.labelsize": 14,
    "ytick.labelsize": 14, "legend.fontsize": 14, "axes.spines.top": False,
    "axes.spines.right": False, "axes.grid": True, "grid.color": "#e3e3e3", "savefig.dpi": 200,
})


def codec(config: str) -> str:
    return "none" if config == "C0" else config.split("-", 1)[1]


def largest_complete_size(a: pd.DataFrame) -> str:
    """Largest size for which every app has every configuration."""
    need = len(APPS) * a["config"].nunique()
    full = a.groupby("size").size()
    full = full[full >= need]
    return a[a["size"].isin(full.index)].sort_values("size_bytes")["size"].iloc[-1]


def save(fig, name: str) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / name, bbox_inches="tight")
    plt.close(fig)
    print("wrote", OUT / name)


def paired_speedup(r: pd.DataFrame, size: str, app: str, config: str) -> tuple[float, int, int]:
    """Geometric mean of C0/config over repetitions, and in how many repetitions config was faster.

    Each repetition runs every configuration in one block, so drift of the host between
    repetitions cancels in the per-repetition ratio.
    """
    d = r[(r["size"] == size) & (r["app"] == app)].pivot_table(index="config", columns="rep", values="duration_s")
    ratio = (d.loc["C0"] / d.loc[config]).dropna()
    return float(np.exp(np.log(ratio).mean())), int((ratio > 1).sum()), len(ratio)


def speedup_heatmap(r: pd.DataFrame, size: str) -> None:
    """Paired speed-up vs C0 for every configuration and job at one size: the summary slide."""
    rows = C1 + C2 + C3
    cells = [[paired_speedup(r, size, app, c) for app, _ in APPS] for c in rows]
    val = np.array([[s for s, _, _ in row] for row in cells])
    fig, ax = plt.subplots(figsize=(9.5, 6.6))
    norm = TwoSlopeNorm(vcenter=1.0, vmin=min(0.85, val.min()), vmax=max(1.15, val.max()))
    im = ax.imshow(val, cmap="PuOr", norm=norm, aspect="auto")
    for i in range(len(rows)):
        for j in range(len(APPS)):
            s, k, n = cells[i][j]
            dark = abs(s - 1.0) > 0.09  # strong colour: light text
            ax.text(j, i, f"{s:.2f}×   {k}/{n}", ha="center", va="center", fontsize=15,
                    color="#f5f5f5" if dark else "#1a1a1a")
    ax.set_xticks(range(len(APPS)), [f"{a_}\n({p})" for a_, p in APPS])
    ax.set_yticks(range(len(rows)), [r.replace("-", "  ") for r in rows])
    ax.xaxis.tick_top()
    ax.grid(False)
    for y in (len(C1) - 0.5, len(C1) + len(C2) - 0.5):
        ax.axhline(y, color="#1a1a1a", lw=2)
    for y, lab in ((1.5, "storage"), (len(C1) + 1, "shuffle"), (len(C1) + len(C2) + 1, "both")):
        ax.text(len(APPS) - 0.35, y, lab, rotation=-90, va="center", ha="left", fontsize=14, color="#555")
    cb = fig.colorbar(im, ax=ax, fraction=0.04, pad=0.12)
    cb.set_label("speed-up vs C0  (>1 = faster)")
    save(fig, "s_speedup_heatmap.png")


def speedup_vs_size(a: pd.DataFrame, configs: list[str], name: str, label: str) -> None:
    fig, axes = plt.subplots(1, 3, figsize=(SLIDE_W, 4.4), sharey=True)
    sizes = a.drop_duplicates("size").sort_values("size_bytes")
    for ax, (app, prof) in zip(axes, APPS):
        ax.axhline(1.0, color="#555", lw=1.2, ls="--")
        for c in configs:
            d = a[(a["app"] == app) & (a["config"] == c)].sort_values("size_bytes")
            if d.empty:
                continue
            k = codec(c)
            ax.errorbar(d["size_bytes"], d["speedup_vs_C0"], yerr=d["speedup_vs_C0_std"], color=CODEC_COLOR[k],
                        marker=CODEC_MARKER[k], ms=9, lw=2.5, capsize=4, label=k)
        ax.set_xscale("log", base=2)
        ax.set_xticks(sizes["size_bytes"], sizes["size_label"])
        ax.minorticks_off()
        ax.margins(x=0.12)
        ax.set_title(f"{app} ({prof})")
    axes[0].set_ylabel(f"speed-up vs C0, {label}")
    h, l = axes[0].get_legend_handles_labels()
    fig.legend(h, l, loc="lower center", ncol=len(l), frameon=False, bbox_to_anchor=(0.5, -0.1))
    save(fig, name)


def bytes_saved(a: pd.DataFrame, size: str) -> None:
    """Disk bytes under storage compression and network bytes under shuffle compression, vs C0."""
    apps = APPS[:2]  # fingerprint moves < 1 MB over the network, so a percentage means nothing
    fig, axes = plt.subplots(1, 2, figsize=(SLIDE_W, 4.6), sharey=True)
    for ax, (configs, col, title) in zip(axes, [(C1, "disk_vs_C0_pct", "disk bytes, storage codec (C1)"),
                                                (C2, "net_vs_C0_pct", "network bytes, shuffle codec (C2)")]):
        w = 0.8 / len(configs)
        for i, c in enumerate(configs):
            k = codec(c)
            ys = [a[(a["size"] == size) & (a["app"] == app) & (a["config"] == c)][col].iloc[0] for app, _ in apps]
            xs = np.arange(len(apps)) + (i - (len(configs) - 1) / 2) * w
            ax.bar(xs, ys, w * 0.92, color=CODEC_COLOR[k], label=k)
            for x, y in zip(xs, ys):
                ax.text(x, y - 1.5, f"{y:.0f}", ha="center", va="top", fontsize=12)
        ax.axhline(0, color="#1a1a1a", lw=1)
        ax.set_xticks(range(len(apps)), [f"{a_}\n({p})" for a_, p in apps])
        ax.set_title(title)
        ax.grid(axis="x", visible=False)
    axes[0].set_ylabel("change vs C0 [%]")
    axes[0].set_ylim(top=0, bottom=min(ax.get_ylim()[0] for ax in axes) - 6)
    h, l = axes[0].get_legend_handles_labels()
    fig.legend(h, l, loc="lower center", ncol=len(l), frameon=False, bbox_to_anchor=(0.5, -0.1))
    save(fig, "s_bytes_saved.png")


def cpu_added(a: pd.DataFrame, size: str) -> None:
    """Executor CPU added by storage compression, per job."""
    fig, ax = plt.subplots(figsize=(SLIDE_W * 0.75, 4.6))
    w = 0.8 / len(C1)
    for i, c in enumerate(C1):
        k = codec(c)
        ys = [a[(a["size"] == size) & (a["app"] == app) & (a["config"] == c)]["exec_cpu_vs_C0_pct"].iloc[0]
              for app, _ in APPS]
        xs = np.arange(len(APPS)) + (i - (len(C1) - 1) / 2) * w
        ax.bar(xs, ys, w * 0.92, color=CODEC_COLOR[k], label=k)
        for x, y in zip(xs, ys):
            ax.text(x, max(y, 0) + 2, f"{y:+.0f}", ha="center", va="bottom", fontsize=12)
    ax.axhline(0, color="#1a1a1a", lw=1)
    ax.set_xticks(range(len(APPS)), [f"{a_}\n({p})" for a_, p in APPS])
    ax.set_ylabel("executor CPU vs C0 [%]")
    ax.legend(frameon=False, ncol=4, loc="upper right")
    ax.grid(axis="x", visible=False)
    save(fig, "s_cpu_added.png")


def _deltas(a: pd.DataFrame) -> pd.DataFrame:
    """Per (app, size, config): change vs C0 in executor CPU, off-CPU task time, CPU outside
    the executors and wall time (seconds per run). See experiments/overhead_analysis.py."""
    a = a.copy()
    a["exec"] = a["executor_cpu_s_mean"]
    a["wait"] = a["executor_run_s_mean"] - a["executor_cpu_s_mean"]
    a["out"] = a["cluster_cpu_busy_s_mean"] - a["executor_cpu_s_mean"]
    a["wall"] = a["duration_s_mean"]
    c0 = a[a["config"] == "C0"].set_index(["app", "size"])[["exec", "wait", "out", "wall"]]
    d = a[a["config"] != "C0"].join(c0, on=["app", "size"], rsuffix="_c0")
    for k in ("exec", "wait", "out", "wall"):
        d[f"d_{k}"] = d[k] - d[f"{k}_c0"]
    return d


def cpu_budget(a: pd.DataFrame, size: str) -> None:
    """Worker CPU vs C0 at one size: added in the executors, removed outside them, and the net."""
    d = _deltas(a)
    d = d[d["size"] == size]
    configs = C1 + C2 + C3
    fig, axes = plt.subplots(1, 3, figsize=(SLIDE_W, 4.8), sharey=True)
    for ax, (app, prof) in zip(axes, APPS):
        g = d[d["app"] == app].set_index("config").loc[configs]
        xs = np.arange(len(configs))
        cols = [CODEC_COLOR[codec(c)] for c in configs]
        ax.bar(xs, g["d_exec"], 0.75, color=cols, label="in the executors")
        ax.bar(xs, g["d_out"], 0.75, color=cols, alpha=0.35, hatch="//", edgecolor="#555", lw=0,
               label="outside (DataNode, kernel, WireGuard)")
        ax.plot(xs, g["d_exec"] + g["d_out"], "o", color="#1a1a1a", ms=7, label="net change")
        ax.axhline(0, color="#1a1a1a", lw=1)
        for x in (len(C1) - 0.5, len(C1) + len(C2) - 0.5):
            ax.axvline(x, color="#999", lw=1, ls=":")
        ax.set_xticks(xs, [c.split("-")[1] for c in configs], rotation=90, fontsize=12)
        for x, lab in ((1.5, "C1"), (len(C1) + 1, "C2"), (len(C1) + len(C2) + 1, "C3")):
            ax.text(x, 1.0, lab, transform=ax.get_xaxis_transform(), ha="center", va="bottom",
                    fontsize=13, color="#555")
        ax.set_title(f"{app} ({prof})", pad=22)
        ax.grid(axis="x", visible=False)
    axes[0].set_ylabel("worker CPU vs C0 [s per run]")
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch
    h = [Patch(color="#777", label="in the executors"),
         Patch(facecolor="#777", alpha=0.35, hatch="//", edgecolor="#555", label="outside (DataNode, kernel, WireGuard)"),
         Line2D([], [], marker="o", ls="", color="#1a1a1a", ms=7, label="net change")]
    fig.legend(handles=h, loc="lower center", ncol=3, frameon=False, bbox_to_anchor=(0.5, -0.14))
    save(fig, "s_cpu_budget.png")


def time_balance(a: pd.DataFrame) -> None:
    """Measured change in wall time vs half of (executor CPU added + off-CPU time changed)."""
    d = _deltas(a)
    pred = (d["d_exec"] + d["d_wait"]) / 2
    r2 = np.corrcoef(pred, d["d_wall"])[0, 1] ** 2
    fig, ax = plt.subplots(figsize=(7.2, 5.4))
    for (app, prof), m in zip(APPS, ("o", "s", "^")):
        g = d[d["app"] == app]
        ax.scatter((g["d_exec"] + g["d_wait"]) / 2, g["d_wall"], s=55, marker=m, alpha=0.8,
                   label=f"{app} ({prof})")
    lo, hi = min(pred.min(), d["d_wall"].min()) - 3, max(pred.max(), d["d_wall"].max()) + 3
    ax.plot([lo, hi], [lo, hi], color="#555", lw=1.2, ls="--")
    ax.set_xlabel("½ (Δ executor CPU + Δ off-CPU time) [s]")
    ax.set_ylabel("measured Δ wall time [s]")
    ax.text(0.04, 0.95, f"R² = {r2:.3f}, n = {len(d)}", transform=ax.transAxes, va="top", fontsize=15)
    ax.legend(frameon=False, loc="lower right", fontsize=13)
    save(fig, "s_time_balance.png")


def wait_vs_size(a: pd.DataFrame, config: str = "C3-lz4") -> None:
    """Waiting removed vs CPU added by one configuration, as the dataset grows."""
    d = _deltas(a)
    d = d[d["config"] == config]
    sizes = a.drop_duplicates("size").sort_values("size_bytes")
    fig, axes = plt.subplots(1, 3, figsize=(SLIDE_W, 4.4), sharey=True)
    for ax, (app, prof) in zip(axes, APPS):
        g = d[d["app"] == app].sort_values("size_bytes")
        ax.plot(g["size_bytes"], -g["d_wait"], "o-", color="#0072B2", lw=2.5, ms=9, label="waiting removed")
        ax.plot(g["size_bytes"], g["d_exec"], "s-", color="#D55E00", lw=2.5, ms=9, label="executor CPU added")
        ax.set_xscale("log", base=2)
        ax.set_xticks(sizes["size_bytes"], [x.replace(" ", "\n") for x in sizes["size_label"]])
        ax.minorticks_off()
        ax.margins(x=0.12)
        ax.set_title(f"{app} ({prof})")
    axes[0].set_ylabel(f"{config} vs C0 [s per run]")
    h, l = axes[0].get_legend_handles_labels()
    fig.legend(h, l, loc="lower center", ncol=2, frameon=False, bbox_to_anchor=(0.5, -0.1))
    save(fig, "s_wait_vs_size.png")


def main() -> None:
    a = pd.read_csv(AGG)
    size = largest_complete_size(a)
    print("largest complete size:", size)
    speedup_heatmap(pd.read_csv(AGG.with_name("runs.csv")), size)
    speedup_vs_size(a, C1, "s_storage_speedup.png", "storage codec (C1)")
    speedup_vs_size(a, C2, "s_shuffle_speedup.png", "shuffle codec (C2)")
    speedup_vs_size(a, C3, "s_both_speedup.png", "both (C3)")
    bytes_saved(a, size)
    cpu_added(a, size)
    cpu_budget(a, size)
    time_balance(a)
    wait_vs_size(a)


if __name__ == "__main__":
    main()
