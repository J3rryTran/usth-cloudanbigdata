"""Convert results/summary/tables.md (written by experiments/report_tables.py) into the
LaTeX appendix tables of the report: docs/report/appendix_tables.tex.

    python3 docs/report/tables_to_tex.py

Each "### <title>" section becomes one table. Per-application sub-tables are stacked in
one tabular, separated by a row naming the application.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "results" / "summary" / "tables.md"
OUT = Path(__file__).resolve().parent / "appendix_tables.tex"

# Section title -> (caption, label). Order follows the markdown file.
CAPTIONS = {
    "Paired speed-up": (
        "Paired speed-up versus C0 at 2\\,GiB: geometric mean of the per-repetition "
        "speed-ups, 95\\,\\% $t$ interval on the log ratio, and number of repetitions "
        "faster than C0 (Section~\\ref{sec:paired}). Values above 1 are faster than C0.",
        "tab:a-paired"),
    "Execution time": (
        "Execution time in seconds, mean $\\pm$ standard deviation over the repetitions.",
        "tab:a-time"),
    "Speed-up vs C0": (
        "Speed-up versus C0 of the same application and size (C0 time / configuration "
        "time), mean $\\pm$ standard deviation. Values above 1 are faster than C0.",
        "tab:a-speedup"),
    "Executor CPU vs C0": (
        "Executor CPU time relative to C0 of the same application and size, in per cent.",
        "tab:a-cpu"),
    "Worker disk bytes vs C0": (
        "Bytes read and written on the workers' disks relative to C0 of the same "
        "application and size, in per cent.",
        "tab:a-disk"),
    "Network bytes received": (
        "Network bytes received on the Tailscale interface of both workers, in GB. "
        "\\texttt{fingerprint} is omitted: it receives less than 0.01\\,GB in every "
        "configuration and its count depends on task placement (Section~\\ref{sec:threats}).",
        "tab:a-net"),
}
SKIP_APPS = {"Network bytes received": {"fingerprint"}}


def tex_cell(s: str) -> str:
    s = s.strip()
    s = s.replace("%", "\\%").replace("±", "$\\pm$")
    # Typographic minus for negative numbers ("-26", "-0").
    s = re.sub(r"(?<![\w.])-(?=\d)", "\N{MINUS SIGN}", s)
    return s


def parse(md: str):
    """Yield (title, [(app or None, header, rows)])."""
    sections: list[tuple[str, list]] = []
    app = None
    for line in md.splitlines():
        if line.startswith("### "):
            sections.append((line[4:].strip(), []))
            app = None
        elif m := re.fullmatch(r"\*\*(\w+)\*\*", line.strip()):
            app = m.group(1)
        elif line.startswith("|"):
            cells = [c.strip() for c in line.strip().strip("|").split("|")]
            if set("".join(cells)) <= set("- :"):
                continue
            blocks = sections[-1][1]
            if not blocks or blocks[-1][0] != app or blocks[-1][3]:
                blocks.append([app, cells, [], False])
            else:
                blocks[-1][2].append(cells)
        elif line.strip() == "" and sections and sections[-1][1]:
            sections[-1][1][-1][3] = True  # close the current block
    return sections


def caption_for(title: str):
    for key, val in CAPTIONS.items():
        if title.startswith(key):
            return key, val
    raise KeyError(title)


def paired_table(header, rows, caption, label) -> str:
    apps = header[1:]
    out = ["\\begin{table}[htbp]", "\\centering\\footnotesize\\setlength{\\tabcolsep}{4pt}",
           f"\\caption{{{caption}}}", f"\\label{{{label}}}",
           "\\begin{tabular}{l" + "rcc" * len(apps) + "}", "\\toprule",
           " & " + " & ".join(f"\\multicolumn{{3}}{{c}}{{\\texttt{{{a}}}}}" for a in apps) + " \\\\",
           " ".join(f"\\cmidrule(lr){{{2 + 3 * i}-{4 + 3 * i}}}" for i in range(len(apps))),
           "Config" + " & speed-up & 95\\,\\% CI & faster" * len(apps) + " \\\\", "\\midrule"]
    for r in rows:
        cells = [r[0]]
        for c in r[1:]:
            m = re.fullmatch(r"([\d.]+) \[([\d.]+), ([\d.]+)\] (\d+/\d+)", c.strip())
            cells += [m.group(1), f"[{m.group(2)}, {m.group(3)}]", m.group(4)]
        out.append(" & ".join(cells) + " \\\\")
    out += ["\\bottomrule", "\\end{tabular}", "\\end{table}", ""]
    return "\n".join(out)


def stacked_table(blocks, caption, label, skip) -> str:
    blocks = [b for b in blocks if b[0] not in skip]
    header = blocks[0][1]
    ncol = len(header)
    out = ["\\begin{table}[htbp]", "\\centering\\small", f"\\caption{{{caption}}}",
           f"\\label{{{label}}}", "\\begin{tabular}{l" + "r" * (ncol - 1) + "}", "\\toprule",
           " & ".join(tex_cell(h) for h in header) + " \\\\"]
    for app, _, rows, _ in blocks:
        out += ["\\midrule",
                f"\\multicolumn{{{ncol}}}{{l}}{{\\textbf{{\\texttt{{{app}}}}}}} \\\\[1pt]"]
        out += [" & ".join(tex_cell(c) for c in r) + " \\\\" for r in rows]
    out += ["\\bottomrule", "\\end{tabular}", "\\end{table}", ""]
    return "\n".join(out)


def main() -> None:
    parts = ["% Generated by docs/report/tables_to_tex.py from results/summary/tables.md."
             " Do not edit by hand.", ""]
    for title, blocks in parse(SRC.read_text()):
        key, (caption, label) = caption_for(title)
        if key == "Paired speed-up":
            _, header, rows, _ = blocks[0]
            parts.append(paired_table(header, rows, caption, label))
        else:
            parts.append(stacked_table(blocks, caption, label, SKIP_APPS.get(key, set())))
        parts.append("\\clearpage" if key in ("Speed-up vs C0",) else "")
    OUT.write_text("\n".join(parts))
    print(f"wrote {OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
