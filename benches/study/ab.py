#!/usr/bin/env python3
"""Run `benches/primitives.rs` of several trees alternately and compare medians.

    benches/study/ab.py [--runs N] [--features F] label=dir ... [-- words]

    mkdir target/base && git archive <commit> | tar -x -C target/base   # the tree to compare against
    benches/study/ab.py --runs 7 base=target/base new=. -- "acquire with room" "no tick"

Each run goes round the trees once, in order, so every tree sees the same drift. For each row
the figure is the median over runs of that run's median ns/op, with the least and the most run
beside it, and the last tree's median over the first's. The words after `--` go to the bench,
which runs the rows whose names contain one of them.

Rows are matched by name, so both trees want the same rows: copy this tree's bench file into
the base if it lacks some, less any row that uses what the base's library has not.

Read a difference of a nanosecond or two as code layout until a build with functions and
blocks aligned shows it too:

    RUSTFLAGS="-C target-feature=+lse -C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=5"

`RUSTFLAGS` takes the place of the flags in `.cargo/config.toml`, so the feature that file
turns on has to be said again here (on aarch64; leave it out elsewhere). Without it every
atomic operation is a call, and the build answers a different question.

Run nothing else heavy meanwhile.
"""
import os, re, statistics, subprocess, sys

def main():
    args = sys.argv[1:]
    rest = []
    if "--" in args:
        at = args.index("--")
        args, rest = args[:at], args[at + 1:]
    runs, bench, features, trees = 5, "primitives", None, []
    i = 0
    while i < len(args):
        if args[i] == "--runs":
            runs = int(args[i + 1]); i += 2
        elif args[i] == "--bench":
            # Accepted for old command lines: `primitives` is the one bench there is.
            bench = args[i + 1]; i += 2
        elif args[i] == "--features":
            features = args[i + 1]; i += 2
        else:
            label, path = args[i].split("=", 1)
            trees.append((label, path)); i += 1
    if features is None:
        features = "internals"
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
    m = re.match(r"^(.{64}) +(\d+) +([\d.]+) +([\d.]+) +([\d.]+) +([\d.]+)$", line)
    if not m:
        return None, None
    return f"{m.group(1).strip()} [{m.group(2)}]", float(m.group(3))

main()
