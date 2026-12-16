#!/usr/bin/env python3
"""Turns the run directories under results/<layout>/ into the tables in the results document.

Reads only what keel-bench wrote (kinds.tsv, summary.txt, events.tsv), so every number in the
document can be regenerated from the committed result files:

    scripts/cluster/tables.py docs/measurements/2026-12-cluster/a docs/measurements/2026-12-cluster/b

cluster.sh writes to results/<layout>/ on the client machine; the December 2026 run was copied
from there into docs/measurements/2026-12-cluster/.
"""

import pathlib
import re
import statistics
import sys


def read_kinds(run):
    rows = {}
    lines = (run / "kinds.tsv").read_text().splitlines()
    header = lines[0].split("\t")
    for line in lines[1:]:
        row = dict(zip(header, line.split("\t")))
        rows[row["kind"]] = row
    return rows


def ms(nanos):
    return float(nanos) / 1e6


def e1(layout):
    """Median of three repetitions per mode and worker count."""
    runs = {}
    for run in sorted((layout / "e1").glob("*-w*-r*")):
        match = re.match(r"(.+)-w(\d+)-r(\d+)$", run.name)
        mode, workers = match.group(1), int(match.group(2))
        kind = "PUT" if mode == "put" else "GET"
        row = read_kinds(run)[kind]
        runs.setdefault((mode, workers), []).append(row)
    print(f"\n### E1, layout {layout.name}: median over repetitions (range of ops/s in brackets)\n")
    print("| mode | workers | n | ops/s | p50 ms | p95 ms | p99 ms | max ms | failed |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for (mode, workers), rows in sorted(runs.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        med = lambda key: statistics.median(float(r[key]) for r in rows)
        spread = [float(r["per_second"]) for r in rows]
        print(
            f"| {mode} | {workers} | {len(rows)} | {med('per_second'):,.0f} "
            f"({min(spread):,.0f}–{max(spread):,.0f}) | {ms(med('p50_ns')):.2f} | {ms(med('p95_ns')):.2f} "
            f"| {ms(med('p99_ns')):.2f} | {ms(med('max_ns')):.1f} | {int(sum(int(r['failed']) for r in rows))} |"
        )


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


def e2(layout):
    run = layout / "e2"
    if not run.exists():
        return
    summary = (run / "summary.txt").read_text()
    trials = section(summary, "failover trials")[1:]
    columns = [line.split() for line in trials]
    print(f"\n### E2, layout {layout.name}: {len(columns)} leader kills\n")
    print("| | min | p50 | p90 | max |")
    print("| --- | ---: | ---: | ---: | ---: |")
    for index, name in [(1, "kill command"), (2, "election"), (3, "first write"), (4, "write gap")]:
        values = sorted(float(c[index]) for c in columns if c[index] != "-")
        missing = sum(1 for c in columns if c[index] == "-")
        if not values:
            print(f"| {name} ms | - | - | - | - |")
            continue
        p90 = values[min(len(values) - 1, int(0.9 * len(values) + 0.999) - 1)]
        note = f" ({missing} not observed)" if missing else ""
        print(
            f"| {name} ms{note} | {values[0]:.1f} | {statistics.median(values):.1f} | {p90:.1f} | {values[-1]:.1f} |"
        )
    print("\n" + next(line for line in summary.splitlines() if line.startswith("verdict")))


def verdicts(layout):
    print(f"\n### Checked histories, layout {layout.name}\n")
    print("| run | operations checked | failed reads dropped | unknown writes | verdict |")
    print("| --- | ---: | ---: | ---: | --- |")
    for summary_file in sorted(layout.glob("**/summary.txt")):
        summary = summary_file.read_text()
        line = next((l for l in summary.splitlines() if l.startswith("verdict")), None)
        if line is None:
            continue
        match = re.match(
            r"verdict: (\w+) \((\d+) operations checked, (\d+) failed reads dropped, (\d+) writes of unknown", line
        )
        name = summary_file.parent.relative_to(layout)
        print(f"| {name} | {match.group(2)} | {match.group(3)} | {match.group(4)} | {match.group(1)} |")


def timeline(summary):
    """Acknowledged operations in each second of the run, from its summary.txt."""
    return [int(x) for line in section(summary, "acknowledged per second") for x in line.split()]


def fault_events(summary):
    """(at, seconds the command took, type, node, was leader, detail) for each PARTITION and HEAL."""
    events = []
    for line in section(summary, "events, seconds from the start of the run"):
        fields = line.split(None, 5)
        if len(fields) >= 5 and fields[1] in ("PARTITION", "HEAL"):
            detail = fields[5] if len(fields) > 5 else ""
            events.append((float(fields[0]), float(fields[4]) / 1000, fields[1], fields[2], fields[3] == "true", detail))
    return events


def partition_windows(summary, warmup=5):
    """Per partition: who was cut off, ops/s while it held, and the same outside every partition.

    "While it held" is every whole second after the partition command returned and before the heal
    was issued. "Outside" is every whole second after the warm-up that overlaps no partition, from
    the partition being issued to two seconds after the heal returned. The protocol for the re-test
    fixes these definitions before the re-test was run.
    """
    seconds = timeline(summary)
    events = fault_events(summary)
    windows, busy = [], set()
    for (at, took, kind, node, leader, _), (heal_at, heal_took, *_rest) in zip(events[0::2], events[1::2]):
        inside = list(range(int(-(-(at + took) // 1)), int(heal_at)))
        windows.append((node, "leader" if leader else "follower", [seconds[i] for i in inside if i < len(seconds)]))
        busy.update(range(int(at), int(heal_at + heal_took) + 3))
    outside = [x for i, x in enumerate(seconds) if i >= warmup and i not in busy]
    return windows, statistics.median(outside) if outside else 0


def partitions(layout):
    runs = sorted(f.parent for f in layout.glob("**/summary.txt") if "partitions" in f.parent.name)
    if not runs:
        return
    print(f"\n### Partitions, layout {layout.name}: acknowledged ops/s while each partition held\n")
    print("| run | cut off | seconds | median while cut off | last 3 s | median outside | ratio |")
    print("| --- | --- | ---: | ---: | ---: | ---: | ---: |")
    for run in runs:
        windows, outside = partition_windows((run / "summary.txt").read_text())
        for node, role, values in windows:
            inside = statistics.median(values) if values else 0
            last = statistics.median(values[-3:]) if values else 0
            ratio = inside / outside if outside else 0
            print(
                f"| {run.relative_to(layout)} | node {node} ({role}) | {len(values)} | {inside:,.0f} "
                f"| {last:,.0f} | {outside:,.0f} | {ratio:.2f} |"
            )


def main(args):
    for path in args:
        layout = pathlib.Path(path)
        e1(layout)
        e2(layout)
        verdicts(layout)
        partitions(layout)


if __name__ == "__main__":
    main(sys.argv[1:])
