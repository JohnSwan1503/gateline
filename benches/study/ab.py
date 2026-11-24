#!/usr/bin/env python3
"""Run a bench of several trees alternately and compare medians.

    benches/study/ab.py [--runs N] [--bench workloads|primitives] [--features F]
                        label=dir ... [-- words]

    mkdir /tmp/base && git archive <commit> | tar -x -C /tmp/base   # the tree to compare against
    benches/study/ab.py --runs 5 base=/tmp/base new=. -- "=acquire" 16/16

Each run goes round the trees once, in order, so every tree sees the same drift. For each row
the figure is the median over runs of that run's median ns/op, with the least and the most run
beside it, and the last tree's median over the first's. The words after `--` go to the bench:
for `workloads`, parts of row names, a whole name after `=`, and columns like `16/4`.

Rows are matched by name, so both trees want the same rows: copy this tree's bench files into
the base if it lacks some, less any row that uses what the base's library has not.

Read a difference under about 15% on a `workloads` row as code layout until a single-thread row
in `primitives` shows it too: the semaphore row, which has none of this crate's code in it, has
moved 4 to 17% between two builds. Run nothing else heavy meanwhile.
"""
import os, re, statistics, subprocess, sys

def main():
    args = sys.argv[1:]
    rest = []
    if "--" in args:
        at = args.index("--")
        args, rest = args[:at], args[at + 1:]
    runs, bench, features, trees = 5, "workloads", None, []
    i = 0
    while i < len(args):
        if args[i] == "--runs":
            runs = int(args[i + 1]); i += 2
        elif args[i] == "--bench":
            bench = args[i + 1]; i += 2
        elif args[i] == "--features":
            features = args[i + 1]; i += 2
        else:
            label, path = args[i].split("=", 1)
            trees.append((label, path)); i += 1
    if features is None:
        features = "tokio" if bench == "workloads" else "internals"
    # Build everything first, so no run waits on a compile.
    for label, path in trees:
        built = subprocess.run(["cargo", "bench", "--bench", bench, "--features", features, "--no-run"],
                               cwd=path, capture_output=True, text=True)
        if built.returncode != 0:
            sys.exit(f"{label}: build failed\n{built.stderr[-3000:]}")
    rows = {}   # key -> label -> [ns]
    order = []
    for run in range(runs):
        for label, path in trees:
            out = subprocess.run(["cargo", "bench", "--bench", bench, "--features", features, "--"] + rest,
                                 cwd=path, capture_output=True, text=True)
            if out.returncode != 0:
                sys.exit(f"{label}: run failed\n{out.stdout[-2000:]}\n{out.stderr[-3000:]}")
            for line in out.stdout.splitlines():
                key, ns = parse(bench, line)
                if key is None:
                    continue
                if key not in rows:
                    rows[key] = {}
                    order.append(key)
                rows[key].setdefault(label, []).append(ns)
        print(f"run {run + 1}/{runs} done", file=sys.stderr, flush=True)
    labels = [label for label, _ in trees]
    width = max(len(k) for k in order) + 2
    head = f"{'row':<{width}}" + "".join(f"{l + ' med':>12}{'least':>8}{'most':>8}" for l in labels)
    if len(labels) > 1:
        head += f"{labels[-1] + '/' + labels[0]:>14}"
    print(head)
    for key in order:
        line = f"{key:<{width}}"
        meds = []
        for l in labels:
            v = rows[key].get(l, [])
            if not v:
                line += f"{'-':>12}{'-':>8}{'-':>8}"; meds.append(None); continue
            m = statistics.median(v); meds.append(m)
            line += f"{m:>12.1f}{min(v):>8.1f}{max(v):>8.1f}"
        if len(labels) > 1 and meds[0] and meds[-1]:
            line += f"{meds[-1] / meds[0]:>14.3f}"
        print(line)

def parse(bench, line):
    if bench == "workloads":
        m = re.match(r"^(.{30}) +(\d+) +(\d+) +([\d.]+) +([\d.]+) +([\d.]+)", line)
        if not m:
            # The bench as the base has it: name, tasks, slots, ns/op, Mops/s.
            m = re.match(r"^(.{36}) +(\d+) +(\d+) +([\d.]+) +([\d.]+)$", line)
            if not m:
                return None, None
        return f"{m.group(1).strip()} {m.group(2)}/{m.group(3)}", float(m.group(4))
    m = re.match(r"^(.{64}) +(\d+) +([\d.]+) +([\d.]+) +([\d.]+) +([\d.]+)$", line)
    if not m:
        return None, None
    return f"{m.group(1).strip()} [{m.group(2)}]", float(m.group(3))

main()
