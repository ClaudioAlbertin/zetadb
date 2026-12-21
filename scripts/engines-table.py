#!/usr/bin/env python3
"""Median of each engine's runs per operation, from bench-engines.sh output.

    scripts/engines-table.py <results.jsonl> [label ...]

Columns are engines (and labels, when several builds are compared); rows are
operations, in ops/s with p99.9 in microseconds, plus write amplification.
"""
import json
import statistics as st
import sys

rows = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
labels = sys.argv[2:]
if labels:
    rows = [r for r in rows if r["label"] in labels]
ops = ["load", "overwrite", "get x1", "get x4", "miss x1", "scan100"]
for value in sorted({r["value"] for r in rows}):
    sub = [r for r in rows if r["value"] == value]
    cols = sorted({(r["label"], r["engine"]) for r in sub}, key=lambda c: (c[1] != "zeta", c[1], c[0]))
    head = ["op"] + [f"{e}@{l}" if len(labels) > 1 else e for l, e in cols]
    print(f"\n### {sub[0]['keys']:,} keys, {value} B values (median of runs; ops/s, p99.9 us)\n")
    print("| " + " | ".join(head) + " |")
    print("|" + "---|" * len(head))
    for op in ops:
        cells = [op]
        for l, e in cols:
            rs = [r for r in sub if r["label"] == l and r["engine"] == e and r["op"] == op]
            if not rs:
                cells.append("")
                continue
            cells.append(
                f"{st.median(r['ops'] for r in rs) / 1e3:,.0f} k ({st.median(r['p999_us'] for r in rs):,.0f}) n={len(rs)}"
            )
        print("| " + " | ".join(cells) + " |")
    for op in ["load_bytes", "overwrite_bytes", "all_bytes"]:
        cells = [op.replace("_bytes", " write amp")]
        for l, e in cols:
            rs = [r for r in sub if r["label"] == l and r["engine"] == e and r["op"] == op]
            cells.append(f"{st.median(r['amp'] for r in rs):.1f}x" if rs else "")
        print("| " + " | ".join(cells) + " |")
    cells = ["max write ms (worst run)"]
    for l, e in cols:
        rs = [r for r in sub if r["label"] == l and r["engine"] == e and r["op"] in ("load", "overwrite")]
        cells.append(f"{max(r['max_ms'] for r in rs):,.1f}" if rs else "")
    print("| " + " | ".join(cells) + " |")
    cells = ["on disk MiB"]
    for l, e in cols:
        rs = [r for r in sub if r["label"] == l and r["engine"] == e and r["op"] == "settle"]
        cells.append(f"{st.median(r['disk_mib'] for r in rs):,.0f}" if rs else "")
    print("| " + " | ".join(cells) + " |")
