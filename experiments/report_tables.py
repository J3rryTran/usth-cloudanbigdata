#!/usr/bin/env python3
"""Markdown tables for docs/report.md, from results/summary/agg.csv (run analyze.py first).

    ~/usth-data/venv/bin/python experiments/report_tables.py > results/summary/tables.md
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
APPS = ["shufflecopy", "textstats", "fingerprint"]
CONFIGS = ["C1-snappy", "C1-lz4", "C1-gzip", "C1-zstd", "C2-snappy", "C2-lz4", "C2-zstd",
           "C3-snappy", "C3-lz4", "C3-zstd"]


def table(a: pd.DataFrame, fmt, title: str) -> str:
    """One table per application: configurations as rows, dataset sizes as columns."""
    sizes = a.drop_duplicates("size").sort_values("size_bytes")
    d = a.set_index(["config", "app", "size"])
    out = [f"### {title}", ""]
    for app in APPS:
        out += [f"**{app}**", "", "| Config | " + " | ".join(sizes["size_label"]) + " |",
                "| --- " * (len(sizes) + 1) + "|"]
        for c in ["C0"] + CONFIGS:
            cells = []
            for size in sizes["size"]:
                try:
                    cells.append(fmt(d.loc[(c, app, size)]))
                except KeyError:
                    cells.append("–")
            out.append(f"| {c} | " + " | ".join(cells) + " |")
        out.append("")
    return "\n".join(out)


# Two-sided 95 % quantiles of Student's t, by degrees of freedom (avoids a scipy dependency).
T975 = {1: 12.706, 2: 4.303, 3: 3.182, 4: 2.776, 5: 2.571, 6: 2.447, 7: 2.365, 8: 2.306, 9: 2.262}


def paired(r: pd.DataFrame, size: str) -> str:
    """Speed-up of each configuration against the C0 run of the same repetition.

    Every repetition runs all configurations of a size in one shuffled block, so host drift between
    repetitions cancels in the ratio. The interval is a t interval on the mean log ratio.
    """
    r = r[r["size"] == size]
    label = r["size_label"].iloc[0]
    out = [f"### Paired speed-up vs C0 at {label} (geometric mean, 95 % CI, repetitions faster than C0)", "",
           "| Config | " + " | ".join(APPS) + " |", "| --- " * (len(APPS) + 1) + "|"]
    piv = {app: r[r["app"] == app].pivot_table(index="config", columns="rep", values="duration_s") for app in APPS}
    for c in CONFIGS:
        cells = []
        for app in APPS:
            d = piv[app]
            ratio = (d.loc["C0"] / d.loc[c]).dropna()
            lr = np.log(ratio)
            n = len(lr)
            m, half = lr.mean(), T975[n - 1] * lr.std(ddof=1) / np.sqrt(n)
            cells.append(f"{np.exp(m):.3f} [{np.exp(m - half):.2f}, {np.exp(m + half):.2f}] {(ratio > 1).sum()}/{n}")
        out.append(f"| {c} | " + " | ".join(cells) + " |")
    return "\n".join(out + [""])


def main() -> None:
    r = pd.read_csv(ROOT / "results" / "summary" / "runs.csv")
    print(paired(r, r.sort_values("size_bytes")["size"].iloc[-1]))
    a = pd.read_csv(ROOT / "results" / "summary" / "agg.csv")
    print(table(a, lambda r: f"{r.duration_s_mean:.1f} ± {r.duration_s_std:.1f}", "Execution time [s], mean ± sd"))
    print(table(a, lambda r: f"{r.speedup_vs_C0:.2f} ± {r.speedup_vs_C0_std:.2f}", "Speed-up vs C0"))
    print(table(a, lambda r: f"{r.exec_cpu_vs_C0_pct:+.0f}", "Executor CPU vs C0 [%]"))
    print(table(a, lambda r: f"{r.disk_vs_C0_pct:+.0f}", "Worker disk bytes vs C0 [%]"))
    print(table(a, lambda r: f"{r.net_ts_rx_bytes_mean / 1e9:.2f}", "Network bytes received [GB]"))


if __name__ == "__main__":
    main()
