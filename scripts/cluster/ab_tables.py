#!/usr/bin/env python3
"""Turns the A/B's run directories into the tables of its results section.

Reads only what keel-bench and ab.sh wrote (each run's kinds.tsv and events.tsv), so every number in
the results can be regenerated from the committed files:

    scripts/cluster/ab_tables.py docs/measurements/2026-12-cluster/ab

The directory holds one folder per block, named <block>-<build> (1-b0, 2-b1, ...), as ab.sh run
writes them under results/ab/ on the client machine.
"""

import pathlib
import re
import statistics
import sys

WORKLOADS = [
    "put-w1",
    "put-w16",
    "put-w64",
    "get-linear-leader-w64",
    "get-linear-followers-w64",
    "get-stale-all-w64",
]


def read_kinds(run):
    lines = (run / "kinds.tsv").read_text().splitlines()
    header = lines[0].split("\t")
    rows = [dict(zip(header, line.split("\t"))) for line in lines[1:]]
    return {row["kind"]: row for row in rows}


def leaders(run):
    """Every node the status poller saw as leader during the run, in order."""
    seen = []
    lines = (run / "events.tsv").read_text().splitlines()
    header = lines[0].split("\t")
    for line in lines[1:]:
        row = dict(zip(header, line.split("\t")))
        if row["type"] == "LEADER" and row["leader"] == "true" and row["node"] not in seen:
            seen.append(row["node"])
    return seen


def runs(root):
    """(block, build, repetition, workload, row of kinds.tsv, leaders) for every run that finished."""
    out = []
    reps = {}
    for block in sorted(root.iterdir(), key=lambda p: int(p.name.split("-")[0]) if p.name[0].isdigit() else 0):
        match = re.fullmatch(r"(\d+)-(b[01])", block.name)
        if not match:
            continue
        number, build = int(match.group(1)), match.group(2)
        reps[build] = reps.get(build, 0) + 1
        for workload in WORKLOADS:
            run = block / workload
            if not (run / "kinds.tsv").exists():
                continue
            kind = "PUT" if workload.startswith("put") else "GET"
            out.append((number, build, reps[build], workload, read_kinds(run)[kind], leaders(run)))
    return out


def ms(nanos):
    return float(nanos) / 1e6


def per_run(all_runs):
    print("\n### Every run\n")
    print("| block | build | rep | workload | ops/s | p50 ms | p99 ms | failed | leader |")
    print("| ---: | --- | ---: | --- | ---: | ---: | ---: | ---: | --- |")
    for number, build, rep, workload, row, led in all_runs:
        print(
            f"| {number} | {build.upper()} | {rep} | {workload} | {float(row['per_second']):,.1f} "
            f"| {ms(row['p50_ns']):.2f} | {ms(row['p99_ns']):.2f} | {row['failed']} | {', '.join(led) or '-'} |"
        )


def compare(all_runs):
    print("\n### B0 against B1: median of three repetitions, range in brackets\n")
    print(
        "| workload | n | B0 ops/s | B1 ops/s | B1/B0 | ranges overlap | B0 p50 ms | B1 p50 ms "
        "| B0 p99 ms | B1 p99 ms |"
    )
    print("| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |")
    for workload in WORKLOADS:
        by_build = {
            build: [row for _, b, _, w, row, _ in all_runs if b == build and w == workload] for build in ("b0", "b1")
        }
        if not by_build["b0"] or not by_build["b1"]:
            continue
        ops = {b: [float(r["per_second"]) for r in rows] for b, rows in by_build.items()}
        med = {b: statistics.median(v) for b, v in ops.items()}
        p50 = {b: ms(statistics.median(float(r["p50_ns"]) for r in rows)) for b, rows in by_build.items()}
        p99 = {b: ms(statistics.median(float(r["p99_ns"]) for r in rows)) for b, rows in by_build.items()}
        overlap = not (min(ops["b1"]) > max(ops["b0"]) or max(ops["b1"]) < min(ops["b0"]))
        n = f"{len(ops['b0'])}+{len(ops['b1'])}"
        print(
            f"| {workload} | {n} | {med['b0']:,.0f} ({min(ops['b0']):,.0f}–{max(ops['b0']):,.0f}) "
            f"| {med['b1']:,.0f} ({min(ops['b1']):,.0f}–{max(ops['b1']):,.0f}) | {med['b1'] / med['b0']:.2f} "
            f"| {'yes' if overlap else 'no'} | {p50['b0']:.2f} | {p50['b1']:.2f} | {p99['b0']:.2f} | {p99['b1']:.2f} |"
        )


def leader_placement(all_runs):
    print("\n### Leader of each run, by build\n")
    print("| build | workload | leaders, repetitions 1 to 3 |")
    print("| --- | --- | --- |")
    for build in ("b0", "b1"):
        for workload in WORKLOADS:
            led = [",".join(l) or "-" for _, b, _, w, _, l in all_runs if b == build and w == workload]
            if led:
                print(f"| {build.upper()} | {workload} | {' / '.join(led)} |")


def section(summary, title):
    """The lines of one titled block of a summary.txt, without its title."""
    lines = summary.splitlines()
    for i, line in enumerate(lines):
        if line.startswith(title):
            out = []
            for rest in lines[i + 1 :]:
                if not rest.strip():
                    break
                out.append(rest)
            return out
    return []


def stalled_seconds(summary, warmup=5):
    """Whole seconds of the measured window with under a tenth of the window's busiest second."""
    seconds = [int(x) for line in section(summary, "acknowledged per second") for x in line.split()][warmup:]
    if not seconds:
        return 0
    floor = max(seconds) / 10
    return sum(1 for x in seconds if x < floor)


def stability(root):
    """Leader changes in every run directory, preloads included, and stalled seconds in each measured run."""
    print("\n### Leader changes and stalls, every run directory\n")
    print("A leader change is a status poll that found a node leading other than the first one seen.")
    print("A stalled second is one with under a tenth of the measured window's busiest second.\n")
    print("| block | run | leaders seen | leader changes | stalled seconds |")
    print("| --- | --- | --- | ---: | ---: |")
    totals = {}
    for block in sorted(root.iterdir(), key=lambda p: int(p.name.split("-")[0]) if p.name[0].isdigit() else 0):
        if not re.fullmatch(r"\d+-b[01]", block.name):
            continue
        build = block.name.split("-")[1]
        total = totals.setdefault(build, {"changes": 0, "stalled": 0, "runs stalled": 0, "measured": 0})
        for run in sorted(p for p in block.iterdir() if (p / "events.tsv").exists()):
            led = leaders(run)
            measured = run.name in WORKLOADS
            stalls = stalled_seconds((run / "summary.txt").read_text()) if measured else "-"
            total["changes"] += max(0, len(led) - 1)
            if measured:
                total["measured"] += 1
                total["stalled"] += stalls
                total["runs stalled"] += 1 if stalls else 0
            print(f"| {block.name} | {run.name} | {', '.join(led) or '-'} | {max(0, len(led) - 1)} | {stalls} |")
    print("\n| build | leader changes | measured runs | runs with a stalled second | stalled seconds |")
    print("| --- | ---: | ---: | ---: | ---: |")
    for build, total in sorted(totals.items()):
        print(
            f"| {build.upper()} | {total['changes']} | {total['measured']} | {total['runs stalled']} "
            f"| {total['stalled']} |"
        )


def reads_by_node(root):
    print("\n### Follower reads by the node that served them\n")
    print("| block | node | acknowledged | ops/s | p50 ms | max ms |")
    print("| --- | --- | ---: | ---: | ---: | ---: |")
    for block in sorted(root.iterdir(), key=lambda p: int(p.name.split("-")[0]) if p.name[0].isdigit() else 0):
        summary_file = block / "get-linear-followers-w64" / "summary.txt"
        if not summary_file.exists():
            continue
        for line in section(summary_file.read_text(), "reads by node")[1:]:
            node, acked, per_second, p50, _p95, _p99, max_ms = line.split()
            print(f"| {block.name} | {node} | {int(acked):,} | {float(per_second):,.1f} | {p50} | {max_ms} |")


def main(args):
    root = pathlib.Path(args[0])
    all_runs = runs(root)
    per_run(all_runs)
    compare(all_runs)
    leader_placement(all_runs)
    stability(root)
    reads_by_node(root)


if __name__ == "__main__":
    main(sys.argv[1:])
