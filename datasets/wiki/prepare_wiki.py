#!/usr/bin/env python3
"""Turn English Wikipedia XML dumps into plain-text benchmark datasets.

    # 1. Extract article paragraphs from each dump part (one process per part)
    python3 datasets/wiki/prepare_wiki.py extract ~/usth-data/wiki/dump/*.bz2 -o ~/usth-data/wiki/text

    # 2. Cut nested prefix subsets of exact sizes and write a manifest
    python3 datasets/wiki/prepare_wiki.py subsets ~/usth-data/wiki/text -o ~/usth-data/wiki/datasets \
        --sizes 256M 512M 1G 2G --order-from datasets/wiki/manifest.json

datasets/wiki/download.sh runs every step, including the download, and verifies the result
against datasets/wiki/SHA256SUMS.

Output format: one paragraph per line, UTF-8, three tab-separated fields

    page_id <TAB> title <TAB> paragraph text

Only main-namespace articles are kept; redirects, templates, tables, references,
file/category links, HTML tags and headings are removed. The cleaning is a
regex approximation of the wikitext grammar, which is enough for a benchmark
corpus with realistic text redundancy. Subsets are prefixes of the same
ordered corpus (articles in dump order), so every smaller dataset is contained in
the larger ones and nothing is duplicated.

Part order: the datasets used in the experiments concatenate the parts in the order
1, 3, 2, 4 (an earlier version of this script fell back to directory order). That order
is recorded in datasets/wiki/manifest.json; pass it with --order-from to rebuild the
same bytes. Without --order-from, parts are taken in numeric order 1, 2, 3, 4.
"""

from __future__ import annotations

import argparse
import bz2
import hashlib
import html
import json
import os
import re
import sys
import time
import xml.etree.ElementTree as ET
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

# --------------------------------------------------------------------------- #
# Wikitext cleaning
# --------------------------------------------------------------------------- #
RE_COMMENT = re.compile(r"<!--.*?-->", re.S)
RE_REF = re.compile(r"<ref\b[^>]*/>|<ref\b[^>]*>.*?</ref\s*>", re.S | re.I)
RE_DROP_BLOCK = re.compile(
    r"<(math|chem|ce|code|syntaxhighlight|source|score|gallery|timeline|graph|imagemap|"
    r"templatedata|mapframe|maplink|nowiki|pre|poem|hiero|inputbox|categorytree)\b[^>]*>.*?</\1\s*>",
    re.S | re.I,
)
RE_TAG = re.compile(r"</?[a-zA-Z][^<>]*>")
RE_TEMPLATE = re.compile(r"\{\{(?:(?!\{\{|\}\}).)*\}\}", re.S)   # innermost {{...}}
RE_TABLE = re.compile(r"\{\|(?:(?!\{\||\|\}).)*\|\}", re.S)        # innermost {| ... |}
RE_LINK = re.compile(r"\[\[([^\[\]]*)\]\]")                        # innermost [[...]]
RE_EXTLINK = re.compile(r"\[(?:https?:|ftp:)?//[^\s\]]+\s*([^\]]*)\]")
RE_BARE_URL = re.compile(r"https?://\S+")
RE_QUOTES = re.compile(r"'{2,}")
RE_LIST = re.compile(r"^[*#:;]+\s*")
RE_SPACE = re.compile(r"\s+")
RE_NAMESPACED = re.compile(r"^:?\s*[A-Za-z][A-Za-z \-]{0,20}:")
SKIP_LINE = ("=", "|", "!", "{", "}", "__", "[[", "<")
MIN_PARAGRAPH = 20


def _repeat(pattern: re.Pattern, repl, text: str, limit: int = 20) -> str:
    for _ in range(limit):
        new = pattern.sub(repl, text)
        if new == text:
            break
        text = new
    return text


def _link(m: re.Match) -> str:
    inner = m.group(1)
    if RE_NAMESPACED.match(inner):          # File:, Category:, interwiki, ...
        return ""
    return inner.split("|")[-1]


def clean_wikitext(text: str) -> list[str]:
    text = RE_COMMENT.sub("", text)
    text = RE_REF.sub("", text)
    text = RE_DROP_BLOCK.sub("", text)
    text = _repeat(RE_TEMPLATE, "", text)
    text = _repeat(RE_TABLE, "", text)
    text = _repeat(RE_LINK, _link, text)
    text = RE_EXTLINK.sub(r"\1", text)
    text = RE_TAG.sub("", text)
    text = RE_QUOTES.sub("", text)
    text = html.unescape(text)
    text = RE_BARE_URL.sub("", text)

    paragraphs = []
    for line in text.split("\n"):
        line = line.strip()
        if not line or line.startswith(SKIP_LINE):
            continue
        line = RE_SPACE.sub(" ", RE_LIST.sub("", line)).strip()
        if len(line) >= MIN_PARAGRAPH and any(c.isalpha() for c in line):
            paragraphs.append(line)
    return paragraphs


# --------------------------------------------------------------------------- #
# Extraction
# --------------------------------------------------------------------------- #
def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def extract_part(src: str, out_dir: str) -> dict:
    t0 = time.time()
    name = Path(src).name.split(".xml")[0]
    out_path = Path(out_dir) / f"{name}.txt"
    tmp_path = out_path.with_suffix(".txt.tmp")
    articles = paragraphs = out_bytes = 0

    with bz2.open(src, "rb") as f, open(tmp_path, "w", encoding="utf-8", newline="\n") as out:
        ns = page_id = title = text = None
        redirect = False
        depth_rev = False
        for event, elem in ET.iterparse(f, events=("start", "end")):
            tag = _local(elem.tag)
            if event == "start":
                if tag == "page":
                    ns = page_id = title = text = None
                    redirect = False
                elif tag == "revision":
                    depth_rev = True
                continue
            if tag == "ns":
                ns = elem.text
            elif tag == "id" and not depth_rev and page_id is None:
                page_id = elem.text
            elif tag == "title":
                title = elem.text
            elif tag == "redirect":
                redirect = True
            elif tag == "text" and depth_rev:
                text = elem.text or ""
            elif tag == "revision":
                depth_rev = False
                elem.clear()
            elif tag == "page":
                if ns == "0" and not redirect and text:
                    paras = clean_wikitext(text)
                    if paras:
                        articles += 1
                        t = RE_SPACE.sub(" ", title or "").strip()
                        for p in paras:
                            line = f"{page_id}\t{t}\t{p}\n"
                            out.write(line)
                            out_bytes += len(line.encode("utf-8"))
                        paragraphs += len(paras)
                elem.clear()
    os.replace(tmp_path, out_path)
    return {
        "source": Path(src).name, "output": out_path.name, "articles": articles,
        "paragraphs": paragraphs, "bytes": out_bytes, "seconds": round(time.time() - t0, 1),
    }


def cmd_extract(args) -> None:
    Path(args.output).mkdir(parents=True, exist_ok=True)
    sources = sorted(args.dumps, key=_part_number)
    with ProcessPoolExecutor(max_workers=args.jobs) as pool:
        results = list(pool.map(extract_part, sources, [args.output] * len(sources)))
    for r in results:
        print(json.dumps(r))
    with open(Path(args.output) / "extract.json", "w") as f:
        json.dump(results, f, indent=2)


def _part_number(path: str) -> int:
    m = re.search(r"pages-articles(\d+)\.", Path(path).name)
    return int(m.group(1)) if m else 0


# --------------------------------------------------------------------------- #
# Subsets
# --------------------------------------------------------------------------- #
UNITS = {"K": 1 << 10, "M": 1 << 20, "G": 1 << 30}


def parse_size(s: str) -> int:
    s = s.strip().upper().rstrip("B").rstrip("I")
    return int(float(s[:-1]) * UNITS[s[-1]]) if s[-1] in UNITS else int(s)


def cmd_subsets(args) -> None:
    parts = sorted(Path(args.text_dir).glob("*.txt"), key=lambda p: _part_number(p.name))
    if args.order_from:
        order = json.loads(Path(args.order_from).read_text())["corpus_parts"]
        by_name = {p.name: p for p in parts}
        missing = [n for n in order if n not in by_name]
        if missing:
            sys.exit(f"Parts listed in {args.order_from} are missing from {args.text_dir}: {missing}")
        parts = [by_name[n] for n in order]
    total = sum(p.stat().st_size for p in parts)
    sizes = sorted((parse_size(s), s.lower()) for s in args.sizes)
    if sizes[-1][0] > total:
        sys.exit(f"Largest subset {sizes[-1][1]} exceeds corpus size {total / 2**30:.2f} GiB")
    out_dir = Path(args.output)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Each subset is written in one pass over the ordered corpus, stopping at the
    # last full line that keeps it within the target size.
    manifest = {"corpus_parts": [p.name for p in parts], "corpus_bytes": total, "datasets": []}
    for target, label in sizes:
        path = out_dir / f"wiki-{label}.txt"
        h = hashlib.sha256()
        written = lines = 0
        pages: set[str] = set()
        words = 0
        done = False
        with open(path, "wb") as out:
            for part in parts:
                with open(part, "rb") as f:
                    for line in f:
                        if written + len(line) > target:
                            done = True
                            break
                        out.write(line)
                        h.update(line)
                        written += len(line)
                        lines += 1
                        pid, _, rest = line.partition(b"\t")
                        pages.add(pid)
                        words += len(rest.split())
                if done:
                    break
        entry = {
            "name": path.stem, "file": path.name, "target_bytes": target, "bytes": written,
            "lines": lines, "articles": len(pages), "words": words, "sha256": h.hexdigest(),
        }
        manifest["datasets"].append(entry)
        print(json.dumps(entry))
    with open(out_dir / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    e = sub.add_parser("extract", help="dump parts (.xml.bz2) -> paragraph text files")
    e.add_argument("dumps", nargs="+")
    e.add_argument("-o", "--output", required=True)
    e.add_argument("-j", "--jobs", type=int, default=4)
    e.set_defaults(func=cmd_extract)
    s = sub.add_parser("subsets", help="ordered corpus -> nested fixed-size datasets")
    s.add_argument("text_dir")
    s.add_argument("-o", "--output", required=True)
    s.add_argument("--sizes", nargs="+", default=["256M", "512M", "1G", "2G"])
    s.add_argument("--order-from", metavar="MANIFEST",
                   help="take the part order from the corpus_parts list of an earlier manifest.json")
    s.set_defaults(func=cmd_subsets)
    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
